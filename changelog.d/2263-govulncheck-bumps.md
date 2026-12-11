Security:

- **golang.org/x/net moves to v0.64.0 (#2263).** v0.62.0 and v0.63.0 carry GO-2026-7051 (excessive CPU in IDNA processing) and GO-2026-7052 (excessive CPU in ReverseProxy trailer forwarding); the root module, `sdk/go` and every module that requires x/net now build against the fixed release, which also raises x/crypto, x/sys, x/text and x/sync to the versions it requires.
