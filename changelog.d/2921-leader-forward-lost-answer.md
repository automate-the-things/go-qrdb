Fixed:

- **A leader-only call that was sent and lost its answer is no longer reported as `NOT_LEADER` (#2921).** When a follower forwarded a call to the leader over QUIC, gRPC, the Unix socket, MCP or the embedded client and the connection dropped or the deadline passed before the answer arrived, the caller got the follower's refusal naming the leader, as if nothing had been applied. It now gets unavailable, or deadline exceeded, with no leader named, and must read the state back before sending the call again. A forward that was never sent still answers the refusal.
- **On gRPC and the Unix socket, a refusal by the leader's own interceptors reaches the caller with its own code (#2921)**, such as `PERMISSION_DENIED`, in place of the follower's `NOT_LEADER`.
- **Concurrent forwards over QUIC no longer close each other's connection (#2921).** First forwards that dial at once share one connection, and a caller that gives up while its stream is opening leaves the connection to the others.
