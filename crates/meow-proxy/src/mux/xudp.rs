use super::{client::DialFn, muxcool::XudpCarrier};
use bytes::Bytes;
use futures::StreamExt;
use meow_common::{MeowError, Metadata, ProxyPacketConn, Result};
use std::collections::{hash_map::RandomState, HashMap};
use std::hash::BuildHasher;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, Weak};
use tokio::sync::{mpsc, Mutex as AsyncMutex, OnceCell};
use tokio::task::JoinHandle;

type Reply = (Bytes, SocketAddr);
type Slot = OnceCell<Association>;

#[derive(Default)]
pub(crate) struct Pool {
    slots: Mutex<Slots>,
    ids: RandomState,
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
        dial: DialFn,
    ) -> Result<Box<dyn ProxyPacketConn>> {
        let destination = metadata
            .dst_ip
            .map(|ip| SocketAddr::new(ip, metadata.dst_port))
            .ok_or_else(|| MeowError::Proxy("XUDP requires a resolved destination".into()))?;
        let key = metadata
            .src_ip
            .zip(metadata.flow_lookup.udp_session_generation())
            .map(|(ip, generation)| (SocketAddr::new(ip, metadata.src_port), generation));
        let (slot, id) = match key {
            Some(key) => (self.slot(key), self.ids.hash_one(key).max(1)),
            None => (Arc::new(Slot::new()), rand::random::<u64>().max(1)),
        };
        let association = slot
            .get_or_try_init(|| Association::open(dial, id.to_be_bytes()))
            .await?;
        let (tx, rx) = mpsc::channel(32);
        {
            let mut replies = association.replies.lock().unwrap();
            if association.carrier.closed() {
                return Err(MeowError::Proxy("XUDP association closed".into()));
            }
            if replies.get(&destination).is_some_and(|tx| !tx.is_closed()) {
                // Two fake IP aliases with the same resolved socket cannot
                // be distinguished by the address carried in a reply.
                return Err(MeowError::Proxy("ambiguous XUDP reply destination".into()));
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
        if let Some(slot) = current.filter(|slot| slot.get().is_none_or(|a| !a.carrier.closed())) {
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
    carrier: Arc<XudpCarrier>,
    replies: Arc<Mutex<HashMap<SocketAddr, mpsc::Sender<Reply>>>>,
    reader: JoinHandle<()>,
}

impl Association {
    async fn open(dial: DialFn, id: [u8; 8]) -> Result<Self> {
        let (carrier, incoming) = XudpCarrier::open(dial().await?, id).await?;
        let carrier = Arc::new(carrier);
        let replies = Arc::new(Mutex::new(HashMap::<SocketAddr, mpsc::Sender<Reply>>::new()));
        let reader = tokio::spawn({
            let carrier = Arc::downgrade(&carrier);
            let replies = Arc::clone(&replies);
            async move {
                tokio::pin!(incoming);
                while let Some((data, from)) = incoming.next().await {
                    let replies = replies.lock().unwrap();
                    // Some UDP protocols reply from a different socket.
                    // Deliver those datagrams once with the actual source.
                    if let Some(tx) = replies.get(&from).or_else(|| replies.values().next()) {
                        let _ = tx.try_send((data, from));
                    }
                }
                let mut replies = replies.lock().unwrap();
                if let Some(carrier) = carrier.upgrade() {
                    carrier.close_session();
                }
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
            .ok_or_else(|| MeowError::Proxy("XUDP association closed".into()))?;
        let output = buf
            .get_mut(..data.len())
            .ok_or_else(|| MeowError::Proxy("XUDP reply exceeds read buffer".into()))?;
        output.copy_from_slice(&data);
        Ok((data.len(), from))
    }

    async fn write_packet(&self, buf: &[u8], addr: &SocketAddr) -> Result<usize> {
        self.slot.get().unwrap().carrier.send(buf, *addr).await
    }

    fn preserves_udp_reply_source(&self) -> bool {
        true
    }

    fn local_addr(&self) -> Result<SocketAddr> {
        Err(MeowError::NotSupported(
            "XUDP has no local UDP address".into(),
        ))
    }

    fn close(&self) -> Result<()> {
        Ok(())
    }
}
