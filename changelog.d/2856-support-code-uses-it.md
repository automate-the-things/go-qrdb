Changed:

- **The key-delivery sender uses the TLS constructor (#2856).** The client a
  node uses to deliver a key is built like every other client: TLS 1.3 only,
  with a hybrid post-quantum key exchange. A refused configuration is logged
  and leaves the node without a sender.
- **The copied WebTransport server accepts no early data (#2856).** It serves
  a connection only after its handshake is complete, and refuses a QUIC
  configuration that allows early data. The REST server already did so.
- **Test-support packages use the TLS constructor (#2856).**
  `qrdbdharness.HTTPSClient` refuses an empty client certificate: every
  request of the client it returns fails with the reason.
