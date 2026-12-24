# internal/webtransport (patched copy of webtransport-go)

This package is a copy of [github.com/quic-go/webtransport-go](https://github.com/quic-go/webtransport-go)
v0.13.0, with its library sources, unit tests, `internal/testdata` and
LICENSE (MIT); NOTICE names the upstream version and the patches. Upstream's
`example/`, `integrationtests/`, `interop/`, `interop_chrome/`, README,
SECURITY.md, go.mod and CI and lint files are not copied. It is a package of
the go-qrdb module, so every module that builds go-qrdb, including an
embedder of the Go SDK, builds this code; a `replace` directive would apply
only when go-qrdb itself is the main module.

## Why

- v0.13.0 does not build against quic-go v0.66.0, which go-qrdb uses.
- v0.13.0 buffers streams for a session that is not established yet without
  limit, and every new stream moves the cleanup deadline. A peer can flood a
  connection with streams that are never CONNECTed and keep them buffered
  forever (draft-ietf-webtrans-http3-16 section 4.6 lets an endpoint limit
  this).
- v0.13.0 queues every stream an established session's peer opens until the
  application accepts it. Without negotiated flow control nothing bounds that
  queue.
- v0.13.0 can deadlock or leave a stream operation blocked: opening a stream
  at the peer's limit with a full capsule queue, a Read or Write left waiting
  for session shutdown after a local cancel, CancelWrite or Close behind a
  Write blocked sending the stream header, and a header write that session
  shutdown cannot end after a local CancelWrite.
- v0.13.0 keeps one accept notification however many streams arrive, so of
  two concurrent `AcceptStream` callers one can stay blocked while a stream
  waits in the queue.
- v0.13.0 departs from draft-ietf-webtrans-http3-16 section 6 on session
  close: it reports a clean FIN on the CONNECT stream as H3_DATAGRAM_ERROR,
  and truncates a WT_CLOSE_SESSION message instead of rejecting one that is
  over 1024 bytes or not UTF-8.

Return to the upstream module once a release fixes all ten patches below
("Dropping this copy").

## Patches

Each `Upstream:` line gives the quic-go/webtransport-go items on the patch's
ground and their state, from a read of the upstream tracker through item
#393 (a later item is not covered); upstream v0.14.0's state for the patch,
from a reading of its sources; and the result of go-qrdb's contract tests
(under "Tests") run against v0.14.0 in place of this copy.

1. **quic-go v0.66.0 `HTTPStream`** (`server.go`). `HTTPStream` now returns
   `(*Stream, error)` and sends the response header only if `WriteHeader`
   came first. `Upgrade` writes the 200 header and then takes over the
   stream. If `HTTPStream` fails, the session is refused with the error. A
   second session without flow control is refused before any header is
   written.
   Upstream: PR quic-go/webtransport-go#381 merged, in v0.14.0; PRs #377,
   #378 and #380 closed unmerged; PR #342 (refuse pooled sessions without
   flow control) merged; for `ErrStreamTakenOver`, none found (tracker read
   to #393). v0.14.0: partial, it refuses the second session before the 200
   but has no `ErrStreamTakenOver`, so go-qrdb does not build against it
   unmodified. Run against v0.14.0, with that branch removed:
   `TestWebTransport_SecondSessionWithoutFlowControlRejected` passes;
   `TestWebTransport_NegotiationFailureOpensNoSession` fails, in its "legacy
   protocol" case (see "Protocol token") and, in two of three runs, at its
   valid-handshake baseline, where the client read H3_DATAGRAM_ERROR.
2. **Bounded pre-session buffering** (`session_manager.go`). A connection
   buffers at most 16 streams per unknown session
   (`maxBufferedStreamsPerSession`) and 64 in total
   (`maxBufferedStreamsPerConn`). A stream past either cap, or for a session
   that recently closed, is reset at once with WT_BUFFERED_STREAM_REJECTED
   (0x3994bd84). "Closed" is the session's own closed state, set before its
   FIN or WT_CLOSE_SESSION is queued, so a stream that arrives while the
   session is still mapped but already closed gets the same code. The cleanup
   deadline starts with the first buffered stream for a session and is never
   renewed.
   Upstream: none found (tracker read to #393); PRs #382 and #385 (stream
   credit released only when a stream is done, and required on user-provided
   QUIC connections) merged, upstream's bound by stream credit, which resets
   nothing and sets no deadline. v0.14.0: absent. Run against v0.14.0:
   `TestWebTransportLibrary_BufferingDeadlineNotExtended` and
   `TestWebTransport_PreSessionStreamFloodIsBounded` fail.
3. **Bounded accept queue** (`streams_map_incoming.go`, `session.go`,
   `config.go`). At most `Config.MaxIncomingStreams` /
   `MaxIncomingUniStreams` streams (`defaultMaxPendingStreams`, 100, when
   unset) wait for `AcceptStream` / `AcceptUniStream`, whether or not flow
   control was negotiated. A stream past the bound is reset with
   WT_BUFFERED_STREAM_REJECTED and its stream credit returned; the session
   stays up. A stream past a negotiated WT_MAX_STREAMS limit still closes the
   session with WT_FLOW_CONTROL_ERROR. The server adds the session to its
   session manager before it sends the 200, and starts the session's CONNECT
   stream loops after: a stream opened as soon as the peer reads the 200
   reaches this queue, not patch 2's buffer, whose cap of 16 refused the rest
   (`TestServerSessionEstablishedWhenResponseSent`).
   Upstream: none found (tracker read to #393); PRs #382 and #385 merged,
   upstream's bound by stream credit, as under patch 2. v0.14.0: absent. Run
   against v0.14.0: `TestWebTransportLibrary_AcceptQueueBounded` fails;
   `TestWebTransportLibrary_StreamLimitExceededClosesSession`, the half
   v0.13.0 already had, passes.
4. **No lock across the stream map** (`session.go`). `OpenStream` and
   `OpenUniStream` no longer hold the session's close lock while opening. At
   the peer's stream limit the map queues WT_STREAMS_BLOCKED, and with a full
   capsule queue that closes the session, which takes the same lock.
   Upstream: none found (tracker read to #393). v0.14.0: absent. Run against
   v0.14.0: `TestWebTransportLibrary_OpenStreamAtPeerLimitDoesNotDeadlock`
   fails at its deadline.
5. **Local cancel ends the session-gone wait** (`receive_stream.go`,
   `send_stream.go`). After the peer resets a stream with WT_SESSION_GONE,
   Read and Write wait for the session to close. `CancelRead` and
   `CancelWrite` take the stream out of the session's map, so they now end
   that wait themselves, with the local `StreamError`.
   Upstream: issue quic-go/webtransport-go#373 closed; PR #374 merged, in
   v0.14.0. v0.14.0: present, in other code. Run against v0.14.0:
   `TestWebTransportLibrary_LocalCancelEndsSessionGoneWait` passes.
6. **CancelWrite and Close do not wait for the stream header**
   (`send_stream.go`). Write sends the stream header without holding the
   header lock. A `CancelWrite` or `Close` during that send returns at once;
   Write finishes the header, then cancels or closes the stream and returns
   their error without sending its payload.
   Upstream: issue quic-go/webtransport-go#386 open; PR #366 open; PR #384
   (documents that `Close` must not be called concurrently with `Write`)
   merged. v0.14.0: absent. Run against v0.14.0: no contract test; a peer
   cannot block the header send, because quic-go buffers the 3-byte header
   without stream credit. The evidence is this copy's
   `TestSendStreamStopWhileWriteSendsHeader` and, at the drop, the upstream
   change that closes #386 with its test.
7. **Every queued stream wakes an acceptor** (`streams_map_incoming.go`).
   The accept queue's notification channel holds one signal. Taking a stream
   off the queue while others remain re-arms it, so a second `AcceptStream`
   or `AcceptUniStream` caller waiting at the same time is woken for the next
   stream.
   Upstream: none found (tracker read to #393). v0.14.0: absent. Run against
   v0.14.0: no contract test; a peer cannot reach the window this patch
   closes, and a test with the patch reverted passed in every run. The
   evidence is this copy's `TestIncomingStreamsMapConcurrentAcceptors` and,
   at the drop, the upstream change that carries the re-arm with its test.
8. **Session shutdown resets a cancelled stream** (`send_stream.go`).
   Session shutdown resets the send stream with WT_SESSION_GONE even after a
   local `CancelWrite`. That cancel's reset waits for the stream header, so
   only the session's reset ends a header write that never gets credit.
   Upstream: issue quic-go/webtransport-go#387 open; PR #366 open. v0.14.0:
   present (its `CancelWrite` does not use `closeOnce`). Run against
   v0.14.0: no contract test, for the reason under patch 6. The evidence is
   this copy's `TestSendStreamCancelWriteThenCloseSessionAbortsHeader` and,
   at the drop, the upstream change that closes #387 with its test.
9. **A clean CONNECT FIN is a remote close** (`session.go`). A FIN on the
   CONNECT stream closes the session like WT_CLOSE_SESSION with code 0 and an
   empty message, and the session answers with a FIN, not a reset. A FIN
   inside a capsule is still H3_DATAGRAM_ERROR. A known capsule whose body
   ends before its field (`capsule.go`) is H3_DATAGRAM_ERROR too. The
   writer's `finishConnectStream`, which this patch adds, resets the CONNECT
   stream with the code of the session's close error, not WT_SESSION_GONE:
   `closeWithError` records that error before it cancels the stream's read
   side, and the read loop it wakes can bring the writer there before
   `closeWithError` resets the write side, so the peer reads the session's
   own code (WT_FLOW_CONTROL_ERROR, say) whichever goroutine resets first.
   Upstream: none found (tracker read to #393); issue
   quic-go/webtransport-go#392 open, on session close, does not show this
   race. v0.14.0: absent, and it has no `finishConnectStream`. Run against
   v0.14.0: `TestWebTransportLibrary_ConnectFINIsCleanClose` fails (reset
   0x33, H3_DATAGRAM_ERROR, for a FIN); `TestWebTransportLibrary_FINInsideCapsuleIsAnError`,
   the half v0.13.0 already had, passes.
10. **WT_CLOSE_SESSION messages are validated** (`capsule.go`,
    `session.go`). A message over 1024 bytes is rejected before its body is
    read, and one that is not UTF-8 after; either closes the session with
    H3_MESSAGE_ERROR.
    Upstream: PR quic-go/webtransport-go#202 merged, which truncates the
    message at 1024 bytes; for refusing an over-long message or checking
    UTF-8, none found (tracker read to #393). v0.14.0: absent (it
    truncates). Run against v0.14.0:
    `TestWebTransportLibrary_CloseSessionMessageValidated` fails in its
    "1025 bytes" and "not UTF-8" cases and passes in "1024 bytes".

## Protocol token

Not a patch: this copy's `isWebTransportProtocol` (`protocol.go`) accepts
only the `webtransport-h3` token, while upstream v0.13.0 and v0.14.0 also
accept the legacy `webtransport` token. go-qrdb's webtransport-session row
accepts only `webtransport-h3`, and
`TestWebTransport_NegotiationFailureOpensNoSession` asserts the 400 for the
legacy token; against v0.14.0 that case fails. Whether a release that
accepts the legacy token can replace this copy is an open owner question
(question 6 of the row's plan).

## TLS and early data

Not a patch: go-qrdb's own rule (SPEC row `tls13-only`), which upstream does
not have to share. `Server` listens with `quic.Listen`, not
`quic.ListenEarly`, and refuses a `QUICConfig` that sets `Allow0RTT`, so it
accepts no early data and serves a connection only after its handshake.
Where the caller gives no TLS configuration, `Server.ListenAndServeTLS` and
`Transport.Dial` build one with `pkg/tlsconfig`, with the h3 ALPN. The tests
are in `server_tls_test.go`. go-qrdb's REST server hands its own accepted
connections to `ServeQUICConn` and uses none of this, so the rule does not
hold up "Dropping this copy".

## Tests

`TestSessionManagerBufferedStreamCaps` and
`TestSessionManagerBufferingDeadlineNotExtended` cover patch 2.
`TestSessionManagerStreamReordering` asserted that each stream renewed the
deadline; its waits now fit inside one deadline.
`TestSessionPendingUniStreamsBounded` covers patch 3,
`TestSessionOpenStreamAtLimitWithFullCapsuleQueue` patch 4,
`TestReceiveStreamCancelRead*DuringSessionGone` and
`TestSendStreamCancelWrite*DuringSessionGone` patch 5, and
`TestSendStreamStopWhileWriteSendsHeader` patch 6,
`TestIncomingStreamsMapConcurrentAcceptors` patch 7,
`TestSendStreamCancelWriteThenCloseSessionAbortsHeader` patch 8,
`TestConnectStreamFINClosesSessionCleanly`,
`TestConnectStreamFINInsideCapsuleIsAnError`,
`TestConnectStreamShortCapsuleBodyIsAnError` and
`TestSessionClosedOnOwnErrorResetsConnectStreamWithItsCode` patch 9, and
`TestParseCloseSessionCapsuleRejectsMalformedMessage`,
`TestParseCloseSessionCapsuleAcceptsLongestMessage` and
`TestMalformedCloseSessionMessageClosesSessionWithMessageError` patch 10.
`TestParseCloseSessionCapsuleMessageTruncation` asserted the truncation that
patch 10 replaces. These tests are inside this copy and go with it.

go-qrdb's contract tests in `pkg/api/rest` drive a started REST server over
a real QUIC connection with a hand-written draft-16 peer, through the
exported API only, so they run unchanged against an upstream release; each
`Upstream:` line gives their result against v0.14.0. By patch:
`TestWebTransport_SecondSessionWithoutFlowControlRejected` and
`TestWebTransport_NegotiationFailureOpensNoSession` patch 1,
`TestWebTransportLibrary_BufferingDeadlineNotExtended` and
`TestWebTransport_PreSessionStreamFloodIsBounded` patch 2,
`TestWebTransportLibrary_AcceptQueueBounded` and
`TestWebTransportLibrary_StreamLimitExceededClosesSession` patch 3,
`TestWebTransportLibrary_OpenStreamAtPeerLimitDoesNotDeadlock` patch 4,
`TestWebTransportLibrary_LocalCancelEndsSessionGoneWait` patch 5,
`TestWebTransportLibrary_ConnectFINIsCleanClose` and
`TestWebTransportLibrary_FINInsideCapsuleIsAnError` patch 9, and
`TestWebTransportLibrary_CloseSessionMessageValidated` patch 10.
`TestWebTransportLibrary_StreamLimitExceededClosesSession` also holds patch
9's close order: its peer reads WT_FLOW_CONTROL_ERROR on the CONNECT stream
reset, never WT_SESSION_GONE.
`TestWebTransportLibrary_StreamCreditReturned` holds a listener's stream
credit, and `TestWebTransport_SessionStreamLimitsConfigured` holds the REST
server to configured session limits. Patches 6, 7 and 8 have no contract
test; their `Upstream:` lines name the evidence.

## Upstream watch

Watched release: v0.14.0

Adapted to quic-go: v0.66.0

Tracker read to: #393

The watched release is the upstream webtransport-go release that every
patch's `Upstream:` line was last read against; the quic-go version is the
one this copy is adapted to, which go.mod requires; the tracker line names
the last quic-go/webtransport-go issue or PR read. Nothing is filed or
commented upstream (ruling 1957). `TestWebTransportCopy_WatchTracksGoMod`
(`test/buildgates`, run by `make test`) reads only files in this repository
and fails when (a) one of the three lines is missing, repeated or malformed;
(b) the quic-go version differs from the one the root go.mod requires; (c)
NOTICE does not name quic-go at that version; (d) a patch's `Upstream:` text
does not name the watched release; or (e) the go.mod of `.`, `sdk/go`,
`sdk/go/gorm/conformance` or `test/clusterproof` requires
`github.com/quic-go/webtransport-go`, which would build this copy and
upstream side by side. A quic-go bump therefore fails `make test` until this
review is made.

Review, whenever go.mod's quic-go changes, and at any time a newer upstream
release or tracker read is handed over:

1. Adapt this copy to the new quic-go, as #1927 did.
2. Read upstream's changes from the watched release to the newest release,
   and the tracker past the last item read. Lanes have no network: the
   coordinator hands this read over.
3. Rewrite every patch's `Upstream:` line against the newest release, in the
   form above: the upstream items and their state, that release's audited
   state of the patch, and the contract test result where a run was made.
4. Update "Upstream changes not carried" below.
5. Run `go test -count=1 -race ./internal/webtransport/...` (this copy's own
   tests, outside `make test`) and the contract tests under "Tests".
6. Set the three lines above and NOTICE.

A release that meets the gate G1 to G4 of `docs/plans/1688.md` is reported to
the coordinator as a candidate for the later swap ("Dropping this copy").

### Upstream changes not carried

From the audit of v0.14.0:

- `ErrStreamClosed`, the changed error of a `Write` after `Close`, and the
  changed `SendStream.Context` cause (upstream #390, #391). Not carried: they
  change what an embedder reads, and belong to the swap.
- The stream-credit release requirement (#382, #385, #389). Not carried: this
  copy leaves stream credit to quic-go's default mode, where credit returns
  without a release call, and `TestWebTransportLibrary_StreamCreditReturned`
  holds the listener to it.
- The legacy `webtransport` protocol token, which upstream accepts and this
  copy refuses ("Protocol token").

## Dropping this copy

The drop is post-alpha (ruling 1957): it is made under the gate G1 to G4 in
`docs/plans/1688.md`, and no slice of row 1688 makes it.

Condition: a tagged upstream webtransport-go release that builds against
the quic-go version go-qrdb requires and covers every patch above, so that
each patch's contract test under "Tests" passes against that release
unchanged, and patches 6, 7 and 8 have the upstream evidence their
`Upstream:` lines name.

Steps, all in one PR:

1. Add the upstream `require` at that tag to go.mod, through node-prep
   (lanes build with GOPROXY=off).
2. Switch every import of
   `github.com/jeremyhahn/go-qrdb/internal/webtransport` to
   `github.com/quic-go/webtransport-go`.
3. Delete `internal/webtransport` outright, with no compatibility shim.
4. Drop the httpsfv hold comment in go.mod.
5. Delete the gate test `test/buildgates/webtransport_copy_test.go`, which
   holds this README to an `Upstream:` line per patch and this section.
6. Update the SPEC row for this copy and `docs/api-server/engineering.md`.

A patch that upstream does not take blocks the drop: keep the copy, rebase
the remaining patches onto the new upstream tag, and update NOTICE, this
README and each `Upstream:` line.
