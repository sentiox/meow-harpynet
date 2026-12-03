use bytes::Bytes;
use meow_common::{MeowError, Metadata, ProxyPacketConn, Result};
use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{mpsc, Mutex as AsyncMutex, OnceCell};
use tokio::task::JoinHandle;

type Reply = (Bytes, SocketAddr);
type Slot = OnceCell<Association>;

#[derive(Default)]
pub(crate) struct Pool {
    slots: Mutex<Slots>,
}

#[derive(Default)]
struct Slots {
    entries: HashMap<(SocketAddr, u64), Weak<Slot>>,
    sweep_at: usize,
}

impl Pool {
    pub(crate) async fn dial(
        &self,
        metadata: &Metadata,
        open: impl Future<Output = Result<Arc<dyn ProxyPacketConn>>>,
    ) -> Result<Box<dyn ProxyPacketConn>> {
        let destination = metadata
            .dst_ip
            .map(|ip| SocketAddr::new(ip, metadata.dst_port))
            .ok_or_else(|| MeowError::Proxy("shared UDP requires a resolved destination".into()))?;
        let key = metadata
            .src_ip
            .zip(metadata.flow_lookup.udp_session_generation())
            .map(|(ip, generation)| (SocketAddr::new(ip, metadata.src_port), generation));
        let slot = match key {
            Some(key) => self.slot(key),
            None => Arc::new(Slot::new()),
        };
        let association = slot.get_or_try_init(|| Association::open(open)).await?;
        let (tx, rx) = mpsc::channel(32);
        {
            let mut replies = association.replies.lock().unwrap();
            if association.reader.is_finished() {
                return Err(MeowError::Proxy("UDP association closed".into()));
            }
            if replies.contains_key(&destination) {
                // Two fake IP aliases with the same resolved socket cannot
                // be distinguished by the address carried in a reply.
                return Err(MeowError::Proxy("ambiguous UDP reply destination".into()));
            }
            replies.insert(destination, tx);
        }
        Ok(Box::new(Endpoint {
            slot,
            destination,
            rx: AsyncMutex::new(rx),
        }))
    }

    fn slot(&self, key: (SocketAddr, u64)) -> Arc<Slot> {
        let mut slots = self.slots.lock().unwrap();
        let current = slots.entries.get(&key).and_then(Weak::upgrade);
        if let Some(slot) =
            current.filter(|slot| slot.get().is_none_or(|a| !a.reader.is_finished()))
        {
            return slot;
        }
        if slots.entries.len() >= slots.sweep_at {
            slots.entries.retain(|_, slot| slot.strong_count() != 0);
            slots.sweep_at = (slots.entries.len() * 2).max(64);
        }
        let slot = Arc::new(Slot::new());
        slots.entries.insert(key, Arc::downgrade(&slot));
        slot
    }
}

struct Association {
    carrier: Arc<dyn ProxyPacketConn>,
    replies: Arc<Mutex<HashMap<SocketAddr, mpsc::Sender<Reply>>>>,
    reader: JoinHandle<()>,
}

impl Association {
    async fn open(open: impl Future<Output = Result<Arc<dyn ProxyPacketConn>>>) -> Result<Self> {
        let carrier = open.await?;
        let replies = Arc::new(Mutex::new(HashMap::<SocketAddr, mpsc::Sender<Reply>>::new()));
        let reader = tokio::spawn({
            let carrier = Arc::clone(&carrier);
            let replies = Arc::clone(&replies);
            async move {
                let mut scratch = vec![0; 65535];
                while let Ok((data, from)) = carrier.read_packet_owned(&mut scratch).await {
                    let replies = replies.lock().unwrap();
                    // Some UDP protocols reply from a different socket.
                    // Deliver those datagrams once with the actual source.
                    if let Some(tx) = replies.get(&from).or_else(|| replies.values().next()) {
                        let _ = tx.try_send((Bytes::from(data), from));
                    }
                }
                let mut replies = replies.lock().unwrap();
                let _ = carrier.close();
                replies.clear();
            }
        });
        Ok(Self {
            carrier,
            replies,
            reader,
        })
    }
}

impl Drop for Association {
    fn drop(&mut self) {
        self.reader.abort();
    }
}

struct Endpoint {
    slot: Arc<Slot>,
    destination: SocketAddr,
    rx: AsyncMutex<mpsc::Receiver<Reply>>,
}

impl Drop for Endpoint {
    fn drop(&mut self) {
        self.slot
            .get()
            .unwrap()
            .replies
            .lock()
            .unwrap()
            .remove(&self.destination);
    }
}

#[async_trait::async_trait]
impl ProxyPacketConn for Endpoint {
    async fn read_packet(&self, buf: &mut [u8]) -> Result<(usize, SocketAddr)> {
        let (data, from) = self
            .rx
            .lock()
            .await
            .recv()
            .await
            .ok_or_else(|| MeowError::Proxy("UDP association closed".into()))?;
        let output = buf
            .get_mut(..data.len())
            .ok_or_else(|| MeowError::Proxy("UDP reply exceeds read buffer".into()))?;
        output.copy_from_slice(&data);
        Ok((data.len(), from))
    }

    async fn write_packet(&self, buf: &[u8], addr: &SocketAddr) -> Result<usize> {
        self.slot
            .get()
            .unwrap()
            .carrier
            .write_packet(buf, addr)
            .await
    }

    fn preserves_udp_reply_source(&self) -> bool {
        true
    }

    fn local_addr(&self) -> Result<SocketAddr> {
        self.slot.get().unwrap().carrier.local_addr()
    }

    fn close(&self) -> Result<()> {
        Ok(())
    }
}
