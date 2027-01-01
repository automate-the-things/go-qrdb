Added:

- **`sdk/go/quiclink`: datagrams beside the streams of a link (#2857).** `Peer.SendDatagram` sends one to the other end, whichever end dialled, and `Endpoint.HandleDatagrams` registers the one handler that takes those of every peer. None is delivered before `Config.Authorize` has accepted its peer, and with no handler they are dropped. A handler that is slow loses datagrams of that peer and does not stop its streams. A datagram larger than the connection carries is a `DatagramTooLargeError` at the sender, which names the size that fits: nothing is fragmented and nothing is sent again.
