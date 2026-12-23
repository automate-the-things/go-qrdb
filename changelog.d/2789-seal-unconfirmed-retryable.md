Fixed:

- **The unconfirmed seal state refusal reads as retryable in the SDK (#2789).** A node that cannot confirm the cluster seal state refuses with `SEAL_STATE_UNCONFIRMED`, and the documentation calls that refusal retryable, but `sdk.IsRetryable` answered false for it and its code read as unknown on every transport. `sdk.IsRetryable` is now true and `sdk.IsErrorCode(err, sdk.ErrUnavailable)` holds, embedded and over REST, gRPC, Unix, QUIC and MCP; a gRPC or Unix `Connect` such a node refuses says the same. What a node sends is unchanged.
