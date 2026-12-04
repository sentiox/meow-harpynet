## Meow HarpyNet 0.32.0

- TCP failures in TProxy now log the routing group, the node selected for that connection, and the outbound protocol.
- Hysteria2 logs the active dial stage on deadline expiry, covering address resolution, QUIC connection and authentication, and TCP or UDP session setup.
- Release builds cover six OpenWrt architectures and three profiles.