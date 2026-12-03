## Meow HarpyNet 0.31.0

- VLESS Vision + REALITY supports opt-in `packet-encoding: xudp` on TProxy.
- Hysteria2 supports opt-in `udp-association: source`. In a router test on the Swedish exit, two STUN destinations reported the same public UDP port.
- The Hysteria2 QUIC receive path handles coalesced UDP datagrams, and outbound dial timeout errors include the last stage reached.
- Router builds cover six architectures and three profiles. HarpyX uses the lightweight Linux binaries.