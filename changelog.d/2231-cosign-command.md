Added:

- **`qrdb vlog cosign` asks a log's co-signers (#2231).** It sends the latest
  signed checkpoint to each `--cosigner` over the C2SP witness protocol, stores
  the lines they return, and prints each co-signer's answer. It fails when the
  log's threshold is not met. In the Go SDK, `CosignHead` does the same and
  `NewHTTPCosigner` is the client of one co-signer.
