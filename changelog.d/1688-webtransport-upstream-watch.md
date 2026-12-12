Changed:

- **A WebTransport session closed on its own error resets the CONNECT stream with that error's code (#1688).** When the server closes a session on an error such as WT_FLOW_CONTROL_ERROR, the peer now reads that code on the CONNECT stream reset, where it could read WT_SESSION_GONE before. go-qrdb carries its patched webtransport-go copy (`internal/webtransport`) for alpha, and the copy's README records the upstream release last read against every patch; `make test` fails when go.mod's quic-go differs from the version the copy is adapted to.
