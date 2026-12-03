#![cfg(all(feature = "vless-vision", feature = "mux"))]

use meow_common::{ConnType, Metadata, Network};
use std::{net::SocketAddr, time::Duration};
use tokio::net::UdpSocket;

/// Run against a local Xray VLESS Vision + REALITY inbound configured with
/// this UUID, short ID and SNI, with a freedom outbound.
#[tokio::test]
#[ignore = "requires a local Xray VLESS Vision + REALITY listener"]
async fn vision_reality_xudp_to_two_udp_sockets() {
    let server: SocketAddr = std::env::var("MEOW_TEST_XUDP_SERVER")
        .unwrap()
        .parse()
        .unwrap();
    assert!(server.ip().is_loopback());
    let public_key = std::env::var("MEOW_TEST_XUDP_PUBLIC_KEY").unwrap();
    let config = meow_config::load_config_from_str(&format!(
        r#"
proxies:
  - name: xudp
    type: vless
    server: "{}"
    port: {}
    uuid: b831381d-6324-4d53-ad4f-8cda48b30811
    udp: true
    tls: true
    flow: xtls-rprx-vision
    servername: www.microsoft.com
    client-fingerprint: chrome
    packet-encoding: xudp
    reality-opts:
      public-key: "{public_key}"
      short-id: "a1b2c3d4"
      support-x25519mlkem768: true
"#,
        server.ip(),
        server.port()
    ))
    .await
    .unwrap();
    let proxy = config.proxies.get("xudp").unwrap();
    assert!(proxy.support_udp());

    tokio::time::timeout(Duration::from_secs(20), async {
        let a = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let b = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let route = |dst: SocketAddr| {
            let metadata = Metadata {
                network: Network::Udp,
                conn_type: ConnType::TProxy,
                src_ip: Some("192.0.2.5".parse().unwrap()),
                src_port: 41234,
                dst_ip: Some(dst.ip()),
                dst_port: dst.port(),
                ..Default::default()
            };
            metadata.flow_lookup.set_udp_session_generation(0);
            metadata
        };
        let dest_a = a.local_addr().unwrap();
        let dest_b = b.local_addr().unwrap();
        let route_a = route(dest_a);
        let route_b = route(dest_b);
        let (to_a, to_b) = tokio::join!(proxy.dial_udp(&route_a), proxy.dial_udp(&route_b));
        let to_a = to_a.unwrap();
        let to_b = to_b.unwrap();
        to_a.write_packet(b"first", &dest_a).await.unwrap();
        to_b.write_packet(b"second", &dest_b).await.unwrap();

        let mut buf = [0; 32];
        let (n, source_a) = a.recv_from(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"first");
        let (n, source_b) = b.recv_from(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"second");
        assert_eq!(
            source_a, source_b,
            "both destinations must see the same server-side UDP socket"
        );
        b.send_to(b"reply b", source_b).await.unwrap();
        a.send_to(b"reply a", source_a).await.unwrap();
        let (n, from) = to_a.read_packet(&mut buf).await.unwrap();
        assert_eq!(from, dest_a);
        assert_eq!(&buf[..n], b"reply a");
        let (n, from) = to_b.read_packet(&mut buf).await.unwrap();
        assert_eq!(from, dest_b);
        assert_eq!(&buf[..n], b"reply b");
    })
    .await
    .expect("local Xray XUDP test timed out");
}
