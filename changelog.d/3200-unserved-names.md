Removed:

- **`qrdb ca info` and `qrdb ca bundle` (#3200).** Both printed the list of issued certificates under another name. Use `qrdb ca list`. The CA's own metadata and a CA+chain bundle are not exposed through the SDK, so no command prints them.
- **`SQLQueryRequest.consistency` on gRPC (#3200).** No server read it. The field is gone from `qrdb.proto`; its number and name are reserved. A client that still sends it gets the same answer as before. `capabilities.WireVersion` is 3.
- **`NoopThresholdInitializer` (#3200).** Nothing constructed it. An embedder that needs a placeholder implements `ThresholdInitializer`.
- **The help text that named `barrier unseal-shares` (#3200).** `qrdb barrier unseal --help` sent the holders of a Shamir barrier to that command, which was never registered. It now names `qrdb barrier quorum submit --op unseal`, which takes one holder's share per call.
