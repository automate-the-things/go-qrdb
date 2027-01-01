// Copyright (c) 2026 Jeremy Hahn
// Copyright (c) 2026 Automate The Things, LLC
//
// This file is part of go-qrdb.
//
// go-qrdb is dual-licensed:
//
// 1. GNU Affero General Public License v3.0 (AGPL-3.0)
//    See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html
//
// 2. Commercial License
//    Contact licensing@automatethethings.com for commercial licensing options.

// Package quic implements the QUIC transport for the QRDB SDK. It
// communicates with the QRDB native QUIC server using a binary wire
// protocol over QUIC streams, providing type-safe KV and admin
// operations with minimal framing overhead.
package quic

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	quicgo "github.com/quic-go/quic-go"
	"google.golang.org/protobuf/proto"

	pb "github.com/jeremyhahn/go-qrdb/pkg/api/grpc/proto/qrdbv1"
	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/replicaconv"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/internal/systemnodesend"
)

// Compile-time interface assertions.
var (
	_ transport.Transport   = (*Transport)(nil)
	_ transport.KVClient    = (*Transport)(nil)
	_ transport.AdminClient = (*Transport)(nil)
)

// Transport implements the QRDB SDK transport interface using native
// QUIC streams with a binary wire protocol. It communicates with the
// QRDB QUIC server, sending protobuf-encoded request payloads and
// receiving protobuf-encoded response payloads over per-RPC
// bidirectional streams.
type Transport struct {
	config    *transport.Config
	conn      *quicgo.Conn
	closed    atomic.Bool
	requestID atomic.Uint64

	// database is the target database scope conveyed on data-plane request
	// frames. An empty string (or the default "system" scope) selects the
	// server's implicit bootstrap database. It is set via WithDatabase.
	database string

	// send, when set, carries every unary request frame in place of a QUIC
	// connection of this transport's own; see NewFrameTransport.
	send FrameSender
}

// FrameSender sends one request frame -- its method, database scope and
// payload -- and returns the status and payload of the frame that answered
// it. An error means no answer arrived.
type FrameSender func(ctx context.Context, method, database string, payload []byte) (status uint16, body []byte, err error)

// NewFrameTransport returns a transport scoped to database that encodes
// every unary call into the request frame it would write to a qrdb QUIC
// listener, and hands that frame to send instead of writing it to a
// connection of its own. Answers are
// decoded, and error statuses mapped, exactly as on a connected transport. It
// needs no Connect; a stream (Watch) has no single frame to hand over and is
// refused with *transport.CapabilityUnsupportedError.
//
// It is how the embedded transport sends a call a non-replica refused to the
// replica that serves it, as the QUIC request the caller would have sent
// there (docs/replica-forwarding).
func NewFrameTransport(database string, send FrameSender) *Transport {
	return &Transport{config: transport.ApplyOptions(), database: transport.NormalizeDatabaseScope(database), send: send}
}

// errFrameStream refuses a stream on a frame transport.
var errFrameStream = &transport.CapabilityUnsupportedError{Message: "quic: a frame transport carries no stream"}

// Compile-time assertion that the QUIC transport supports database scoping.
var _ transport.DatabaseScoper = (*Transport)(nil)

// WithDatabase returns a database-scoped clone of the transport that conveys
// the given database scope on its data-plane request frames while sharing the
// parent's underlying QUIC connection. Scoping to the empty string or the
// default "system" database yields an unscoped clone (no database is sent). It
// implements transport.DatabaseScoper.
func (t *Transport) withDatabase(database string) *Transport {
	clone := &Transport{
		config:   t.config,
		conn:     t.conn,
		database: transport.NormalizeDatabaseScope(database),
		send:     t.send,
	}
	clone.closed.Store(t.closed.Load())
	return clone
}

// WithDatabase implements transport.DatabaseScoper. Scoping a network
// transport never fails: the database travels with every data-plane request
// and the server resolves it.
func (t *Transport) WithDatabase(database string) (transport.Transport, error) {
	return t.withDatabase(database), nil
}

// New creates a new QUIC transport with the given options. The transport
// is not connected until Connect is called.
func New(opts ...transport.Option) (*Transport, error) {
	cfg := transport.ApplyOptions(opts...)

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	return &Transport{config: cfg}, nil
}

// connectBackoffInitial and connectBackoffMax bound the pause between connect
// attempts: it doubles from the first to the second, so a refused attempt is
// retried promptly and a server that stays away is not hammered.
const (
	connectBackoffInitial = 50 * time.Millisecond
	connectBackoffMax     = time.Second
)

// connectProbeTimeout bounds the health probe of one connect attempt. One
// probe on a fresh connection answers in a round trip; a probe still
// unanswered after this is a stalled stream, and a fresh connection is
// likelier to succeed than waiting longer on it.
const connectProbeTimeout = 5 * time.Second

// probeBound returns the bound on one attempt's health probe under ctx, which
// must carry a deadline: connectProbeTimeout or a third of the time left,
// whichever is shorter, so even a short bound leaves room for at least two
// more attempts. It is zero or negative once the deadline has passed.
func probeBound(ctx context.Context) time.Duration {
	deadline, _ := ctx.Deadline()
	return min(connectProbeTimeout, time.Until(deadline)/3)
}

// Connect establishes the QUIC connection to the QRDB server and confirms
// it answers a health check. QUIC always requires TLS; ALPN must select
// wire.ProtocolV3 (see buildTLSConfig), and any other selection is refused.
//
// The bound on connecting is the caller's: ctx's deadline narrowed by the
// configured timeout (transport.WithTimeout, the CLI's --timeout), exactly
// as every call is bounded. Within it a failed attempt -- a handshake lost
// on a busy host, a server that sheds the connection, a health probe that
// does not complete -- is retried with bounded backoff, as the gRPC
// transport waits for its connection to become ready. A failure no retry
// can cure (an unverifiable certificate, a foreign ALPN) ends Connect at
// once. Each attempt's health probe is bounded by connectProbeTimeout or a
// third of the bound left, whichever is shorter, so a probe the server never
// answers is retried on a fresh connection instead of spending the whole
// bound. With no bound at all there is nothing to retry within, so one
// attempt is made.
//
// Health is a no-login verb on every transport (pkg/api/publicverbs), so
// with no client certificate and no token Connect succeeds: the server
// refuses the caller with StatusUnauthenticated at its first call that
// needs an identity, not here (ruling 264(b)). A client certificate the
// server cannot verify ends the handshake instead, so Connect fails.
func (t *Transport) Connect(ctx context.Context) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	cctx, cancel := t.callContext(ctx)
	defer cancel()

	_, bounded := cctx.Deadline()
	backoff := connectBackoffInitial
	var last error
	for attempt := 1; ; attempt++ {
		err := t.connectOnce(cctx)
		if err == nil {
			return nil
		}
		last = lastConnectFailure(last, err, boundSpent(cctx))
		if !bounded || !retryableConnect(err) || t.closed.Load() {
			return err
		}

		timer := time.NewTimer(backoff)
		select {
		case <-cctx.Done():
			timer.Stop()
			return &transport.ConnectionError{
				Address: t.config.Address,
				Err:     &connectBoundError{Attempts: attempt, Err: cctx.Err(), Last: last},
			}
		case <-timer.C:
		}
		backoff = min(2*backoff, connectBackoffMax)
	}
}

// connectOnce makes one connection attempt: a dial, then a health probe on
// the new connection. A failed probe closes the connection it ran on. Under a
// bounded ctx the probe is bounded by probeBound, so a stream the server
// never answers ends this attempt and leaves the rest of the bound to the
// next; with no bound the probe runs under ctx unchanged.
func (t *Transport) connectOnce(ctx context.Context) error {
	if err := t.dial(ctx); err != nil {
		return err
	}
	pctx := ctx
	if _, bounded := ctx.Deadline(); bounded {
		var pcancel context.CancelFunc
		pctx, pcancel = context.WithTimeout(ctx, probeBound(ctx))
		defer pcancel()
	}
	if err := t.probeHealth(pctx); err != nil {
		_ = t.conn.CloseWithError(0, "health check failed")
		t.conn = nil
		// A server that refuses the caller's credential has answered: its
		// typed refusal is the result, as on every other transport, not a
		// connectivity failure.
		if refusal, ok := callerRefusal(err); ok {
			return refusal
		}
		return &transport.ConnectionError{
			Address: t.config.Address,
			Err:     &dialError{Err: err},
		}
	}
	return nil
}

// retryableConnect reports whether another connect attempt could succeed
// where err failed: anything but a TLS handshake failure -- a certificate
// either side does not accept, or no protocol in common, raised as a QUIC
// CRYPTO_ERROR by whichever side refused --, a server that is not a qrdb
// QUIC listener, or a server that refuses the caller's credential. Those are
// configuration or a verdict, and a retry meets them again.
func retryableConnect(err error) bool {
	var tlsErr *quicgo.TransportError
	if errors.As(err, &tlsErr) && tlsErr.ErrorCode.IsCryptoError() {
		return false
	}
	if _, ok := callerRefusal(err); ok {
		return false
	}
	var alpn *alpnMismatchError
	return !errors.As(err, &alpn)
}

// lastConnectFailure returns the failure Connect reports as its last
// attempt's, given the one held so far (nil before the first), the newest
// attempt's error, and whether the caller's bound is spent. An attempt the
// bound itself cut short says nothing about the server, so once a failure is
// held it does not replace it: its error wraps context.DeadlineExceeded or
// context.Canceled (the deadline or cancel can hit the attempt a moment
// before the context reports Done), or the bound was already spent.
func lastConnectFailure(last, err error, spent bool) error {
	if last == nil {
		return err
	}
	if spent || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return last
	}
	return err
}

// boundSpent reports whether ctx's bound has ended: ctx is done, or its
// deadline has passed though its timer has not fired yet. call sets the same
// deadline on the stream, and that timer can fire first, so an attempt the
// bound cut short can return while ctx.Err is still nil.
func boundSpent(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}

// callerRefusal returns the server's typed refusal of the caller when err
// carries one: of its credential (wire.StatusUnauthenticated) -- a revoked
// or unbound certificate, or an account whose lifecycle forbids it to
// authenticate -- or of its address under the client-address rate limit
// (wire.StatusResourceExhausted, with the RetryInfo the server sent). The
// server reached that verdict, so an immediate retry meets it again.
func callerRefusal(err error) (*transport.RequestError, bool) {
	var reqErr *transport.RequestError
	if errors.As(err, &reqErr) && (reqErr.StatusCode == int(wire.StatusUnauthenticated) ||
		reqErr.StatusCode == int(wire.StatusResourceExhausted)) {
		return reqErr, true
	}
	return nil, false
}

// dial opens the QUIC connection and negotiates ProtocolV3, without the
// health probe Connect performs. ensureConn (used by RedeemInvitation)
// calls it directly: RedeemInvitation, like Health, is a no-login verb
// (pkg/api/publicverbs; see transport.InvitationClient), and an unconnected
// client redeeming an invitation needs no health round trip first.
func (t *Transport) dial(ctx context.Context) error {
	tlsCfg, err := t.buildTLSConfig()
	if err != nil {
		return err
	}

	addr := stripScheme(t.config.Address)

	quicCfg := &quicgo.Config{
		MaxIdleTimeout:     30 * time.Second,
		KeepAlivePeriod:    10 * time.Second,
		MaxIncomingStreams: 1000,
	}

	// ctx bounds the handshake; Connect retries a failed one within the
	// caller's bound.
	conn, err := quicgo.DialAddr(ctx, addr, tlsCfg, quicCfg)
	if err != nil {
		if noApplicationProtocol(err) {
			// The server speaks none of the protocols offered: a release
			// outside the adjacent range (SPEC row rolling-upgrades).
			return &transport.ConnectionError{
				Address: t.config.Address,
				Err:     &protocolRefusedError{Offered: slices.Clone(tlsCfg.NextProtos), Err: err},
			}
		}
		return &transport.ConnectionError{
			Address: t.config.Address,
			Err:     &dialError{Err: err},
		}
	}

	// A caller-supplied TLS config may offer other protocols alongside
	// wire.Protocols, and a server that is not a qrdb QUIC listener could
	// select one of them. Every call on this connection relies on the qrdb
	// frame protocol's stream discipline, so anything else is refused rather
	// than spoken to.
	if got := conn.ConnectionState().TLS.NegotiatedProtocol; !wire.Accepts(got) {
		_ = conn.CloseWithError(0, "unsupported protocol")
		return &transport.ConnectionError{
			Address: t.config.Address,
			Err:     &alpnMismatchError{Negotiated: got},
		}
	}

	t.conn = conn
	return nil
}

// ensureConn dials if no connection (and no frame sender) is already in
// place. See dial's doc comment for why RedeemInvitation uses this instead
// of Connect.
func (t *Transport) ensureConn(ctx context.Context) error {
	if t.send != nil || t.conn != nil {
		return nil
	}
	return t.dial(ctx)
}

// Close shuts down the QUIC connection and releases all resources.
func (t *Transport) Close() error {
	if t.closed.Swap(true) {
		return nil
	}
	if t.conn != nil {
		return t.conn.CloseWithError(0, "client closed")
	}
	return nil
}

// Healthy returns true if the QUIC connection is active and the server
// responds to a health check. An authenticated identity that is reachable
// but not personally authorized to call admin.Health (see
// reachableButUnauthorized) still counts as healthy: authorization is a
// per-RPC decision, not a connectivity signal -- a barrier officer's
// short-lived claim-cert identity, for example, is never granted the
// admin:health permission but must still be able to Connect() and drive
// the share-claim RPCs it IS authorized for.
func (t *Transport) Healthy(ctx context.Context) bool {
	if t.closed.Load() || t.conn == nil {
		return false
	}

	return t.probeHealth(ctx) == nil
}

// probeHealth returns nil when the server answers a health check. A server
// that refuses the caller (PermissionDenied) or is sealed counts as
// answering: it is up, and an operator must be able to reach it.
func (t *Transport) probeHealth(ctx context.Context) error {
	resp, err := t.Health(ctx)
	switch {
	case err == nil && resp.Status != "":
		return nil
	case err == nil:
		return &healthCheckError{}
	case reachableButUnauthorized(err) || reachableButSealed(err):
		return nil
	default:
		return &healthCheckError{Err: err}
	}
}

// reachableButUnauthorized reports whether err is a *transport.RequestError
// wrapping a QUIC wire-protocol status indicating the server was reached,
// authenticated the caller's TLS client certificate, and answered the
// admin.Health RPC, but rejected it purely on AUTHORIZATION grounds
// (wire.StatusPermissionDenied) rather than a connectivity failure.
// wire.StatusUnauthenticated is deliberately EXCLUDED: Health is a no-login
// verb (pkg/api/publicverbs), so a caller with no credential is answered,
// and an Unauthenticated answer is a typed refusal Connect returns as
// such. See the identical
// helper in sdk/go/transport/grpc/transport.go for the full rationale.
// permissionDeniedStatus is the RequestError.StatusCode of a call the server
// refused on the caller's permissions.
const permissionDeniedStatus = int(wire.StatusPermissionDenied)

func reachableButUnauthorized(err error) bool {
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		return false
	}
	switch uint16(reqErr.StatusCode) {
	case wire.StatusPermissionDenied:
		return true
	default:
		return false
	}
}

// reachableButSealed reports whether err is a sealed node's refusal: the
// server was reached and answered, and serves nothing but the unseal call
// until its barrier is unsealed. A sealed node is up, so it counts as
// connected — the caller connecting to it is usually the one about to unseal.
func reachableButSealed(err error) bool {
	return transport.IsBarrierSealed(err)
}

// Request performs a generic QUIC wire protocol request by method name.
// This method is not supported for the QUIC transport; callers should
// use the typed KVClient and AdminClient methods instead. The request's PIN
// buffers are still wiped: the caller handed them to the transport.
func (t *Transport) Request(_ context.Context, method string, req, _ any) error {
	if w, ok := req.(interface{ WipePINs() }); ok {
		defer w.WipePINs()
	}
	if err := transport.RefuseConsumedPINs(method, req); err != nil {
		return err
	}
	return &transport.NotImplementedError{Method: "Request(" + method + ")"}
}

// ---------------------------------------------------------------------------
// KVClient implementation
// ---------------------------------------------------------------------------

// Put stores a key-value pair through Raft consensus. When opts specify a
// write mode, the WriteMode proto field is set on the request so the server
// routes to the appropriate write path. Omitting opts preserves the existing
// default (sync/quorum) behavior.
func (t *Transport) Put(ctx context.Context, key string, value []byte, opts ...transport.WriteOption) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.PutRequest{
		Key:       key,
		Value:     value,
		WriteMode: protoWriteMode(opts...),
	})
	if err != nil {
		return &transport.RequestError{Method: "Put", Err: err}
	}

	_, err = t.call(ctx, "kv.Put", payload)
	if err != nil {
		return err
	}
	return nil
}

// Get retrieves a value by key. When opts specify a consistency level, the
// ConsistencyLevel proto field is set on the request so the server routes to
// the appropriate read path. Omitting opts preserves the existing default
// (linearizable) behavior. Returns KeyNotFoundError when the server responds
// with a key-not-found error.
func (t *Transport) Get(ctx context.Context, key string, opts ...transport.ReadOption) ([]byte, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.GetRequest{
		Key:         key,
		Consistency: protoConsistency(opts...),
	})
	if err != nil {
		return nil, &transport.RequestError{Method: "Get", Err: err}
	}

	respPayload, err := t.call(ctx, "kv.Get", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.GetResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "Get", Err: err}
	}
	return resp.GetValue(), nil
}

// Delete removes a key through Raft consensus. When opts specify a write
// mode, the WriteMode proto field is set on the request.
func (t *Transport) Delete(ctx context.Context, key string, opts ...transport.WriteOption) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.DeleteRequest{
		Key:       key,
		WriteMode: protoWriteMode(opts...),
	})
	if err != nil {
		return &transport.RequestError{Method: "Delete", Err: err}
	}

	_, err = t.call(ctx, "kv.Delete", payload)
	if err != nil {
		return err
	}
	return nil
}

// List returns sorted keys matching the given prefix. When opts specify a
// consistency level, the ConsistencyLevel proto field is set on the request.
// An empty prefix returns all keys.
func (t *Transport) List(ctx context.Context, prefix string, opts ...transport.ReadOption) ([]string, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.ListRequest{
		Prefix:      prefix,
		Consistency: protoConsistency(opts...),
	})
	if err != nil {
		return nil, &transport.RequestError{Method: "List", Err: err}
	}

	respPayload, err := t.call(ctx, "kv.List", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.ListResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "List", Err: err}
	}
	return resp.GetKeys(), nil
}

// Scan returns all key-value pairs matching the given prefix. When opts
// specify a consistency level, the ConsistencyLevel proto field is set on
// the request.
func (t *Transport) Scan(ctx context.Context, prefix string, opts ...transport.ReadOption) (map[string][]byte, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.ScanRequest{
		Prefix:      prefix,
		Consistency: protoConsistency(opts...),
	})
	if err != nil {
		return nil, &transport.RequestError{Method: "Scan", Err: err}
	}

	respPayload, err := t.call(ctx, "kv.Scan", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.ScanResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "Scan", Err: err}
	}

	result := make(map[string][]byte, len(resp.GetPairs()))
	for k, v := range resp.GetPairs() {
		result[k] = v
	}
	return result, nil
}

// Exists checks whether a key exists. Performs a check via Get.
func (t *Transport) Exists(ctx context.Context, key string, opts ...transport.ReadOption) (bool, error) {
	_, err := t.Get(ctx, key, opts...)
	if err != nil {
		var knf *transport.KeyNotFoundError
		if errors.As(err, &knf) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// ---------------------------------------------------------------------------
// AdminClient implementation
// ---------------------------------------------------------------------------

// Health returns the health status of the QRDB node.
func (t *Transport) Health(ctx context.Context) (*transport.HealthResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	respPayload, err := t.call(ctx, "admin.Health", nil)
	if err != nil {
		return nil, err
	}

	var resp pb.HealthResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "Health", Err: err}
	}

	return &transport.HealthResponse{
		Status:             resp.GetStatus(),
		IsLeader:           resp.GetLeader(),
		DiagnosticsDropped: resp.GetDiagnosticsDropped(),
	}, nil
}

// Status returns detailed node and shard status information.
func (t *Transport) Status(ctx context.Context) (*transport.StatusResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	respPayload, err := t.call(ctx, "admin.Status", nil)
	if err != nil {
		return nil, err
	}

	var resp pb.StatusResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "Status", Err: err}
	}

	return &transport.StatusResponse{
		NodeID:      resp.GetNodeId(),
		RaftAddress: resp.GetRaftAddress(),
		IsLeader:    resp.GetIsLeader(),
		LeaderID:    resp.GetLeaderId(),
		ShardCount:  int(resp.GetShardCount()),
		IsDraining:  resp.GetIsDraining(),
	}, nil
}

// Peers returns the peer membership for all loaded shards.
func (t *Transport) Peers(ctx context.Context) (*transport.PeersResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	respPayload, err := t.call(ctx, "admin.Peers", nil)
	if err != nil {
		return nil, err
	}

	var resp pb.PeersResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "Peers", Err: err}
	}

	shards := make([]transport.ShardPeers, 0, len(resp.GetShards()))
	for _, sp := range resp.GetShards() {
		peers := make([]transport.PeerInfo, 0, len(sp.GetPeers()))
		for _, p := range sp.GetPeers() {
			peers = append(peers, transport.PeerInfo{
				ReplicaID: p.GetReplicaId(),
				Address:   p.GetAddress(),
				IsLeader:  p.GetIsLeader(),
			})
		}
		shards = append(shards, transport.ShardPeers{
			ShardID:  sp.GetShardId(),
			LeaderID: sp.GetLeaderId(),
			Peers:    peers,
		})
	}

	return &transport.PeersResponse{Shards: shards}, nil
}

// AddMember adds a new replica to the specified shard.
func (t *Transport) AddMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.AddMemberRequest{
		ShardId:        shardID,
		ReplicaId:      replicaID,
		RaftAddress:    raftAddr,
		MemberIdentity: identity,
	})
	if err != nil {
		return &transport.RequestError{Method: "AddMember", Err: err}
	}

	_, err = t.call(ctx, "admin.AddMember", payload)
	if err != nil {
		return err
	}
	return nil
}

// RemoveMember removes a replica from the specified shard.
func (t *Transport) RemoveMember(ctx context.Context, shardID, replicaID uint64) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.RemoveMemberRequest{
		ShardId:   shardID,
		ReplicaId: replicaID,
	})
	if err != nil {
		return &transport.RequestError{Method: "RemoveMember", Err: err}
	}

	_, err = t.call(ctx, "admin.RemoveMember", payload)
	if err != nil {
		return err
	}
	return nil
}

// PromoteMember promotes a committed observer of the specified shard to a
// voter.
func (t *Transport) PromoteMember(ctx context.Context, shardID, replicaID uint64) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.PromoteMemberRequest{
		ShardId:   shardID,
		ReplicaId: replicaID,
	})
	if err != nil {
		return &transport.RequestError{Method: "PromoteMember", Err: err}
	}

	_, err = t.call(ctx, "admin.PromoteMember", payload)
	if err != nil {
		return err
	}
	return nil
}

// RetireJoinIdentity permanently refuses any future admission for a node
// identity.
func (t *Transport) RetireJoinIdentity(ctx context.Context, nodeID, reason string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.RetireJoinIdentityRequest{
		NodeId: nodeID,
		Reason: reason,
	})
	if err != nil {
		return &transport.RequestError{Method: "RetireJoinIdentity", Err: err}
	}

	_, err = t.call(ctx, "admin.RetireJoinIdentity", payload)
	if err != nil {
		return err
	}
	return nil
}

// SetSystemNode records whether an admitted node is one of the system
// tenant's own. Implements transport.SystemNodeSetter.
func (t *Transport) SetSystemNode(ctx context.Context, replicaID uint64, systemNode bool) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.SetSystemNodeRequest{ReplicaId: replicaID, SystemNode: &systemNode})
	if err != nil {
		return &transport.RequestError{Method: "SetSystemNode", Err: err}
	}
	_, err = t.call(ctx, "admin.SetSystemNode", payload)
	return err
}

var _ transport.SystemNodeSetter = (*Transport)(nil)

// RequestSnapshot triggers an asynchronous snapshot for the specified shard.
func (t *Transport) RequestSnapshot(ctx context.Context, shardID uint64) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.RequestSnapshotMessage{
		ShardId: shardID,
	})
	if err != nil {
		return &transport.RequestError{Method: "RequestSnapshot", Err: err}
	}

	_, err = t.call(ctx, "admin.RequestSnapshot", payload)
	if err != nil {
		return err
	}
	return nil
}

// Drain transitions the host into drain mode.
func (t *Transport) Drain(ctx context.Context) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	_, err := t.call(ctx, "admin.Drain", nil)
	if err != nil {
		return err
	}
	return nil
}

// Capabilities returns the compile-time feature set of the QRDB node.
func (t *Transport) Capabilities(ctx context.Context) (*transport.CapabilitiesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	respPayload, err := t.call(ctx, "admin.Capabilities", nil)
	if err != nil {
		return nil, err
	}

	var resp pb.CapabilitiesResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "Capabilities", Err: err}
	}

	return &transport.CapabilitiesResponse{
		Mode:        resp.GetMode(),
		WireVersion: resp.GetWireVersion(),
		KV:          resp.GetKv(),
		MVCC:        resp.GetMvcc(),
		Transaction: resp.GetTransaction(),
		Batch:       resp.GetBatch(),
		Watch:       resp.GetWatch(),
		Lease:       resp.GetLease(),
		Lock:        resp.GetLock(),
		Index:       resp.GetIndex(),
		Cluster:     resp.GetCluster(),
		Backup:      resp.GetBackup(),
		Rebalance:   resp.GetRebalance(),
		TimeSeries:  resp.GetTimeSeries(),
		Vector:      resp.GetVector(),
		SQL:         resp.GetSql(),
		MySQL:       resp.GetMysql(),
		PostgreSQL:  resp.GetPostgresql(),
		Etcd:        resp.GetEtcd(),
		FTS:         resp.GetFts(),
		RAG:         resp.GetRag(),

		UnencryptedAtRest: resp.GetUnencryptedAtRest(),
		ActiveFeatures:    resp.GetActiveFeatures(),
	}, nil
}

// StartShard initializes and starts a Raft group for the given shard.
func (t *Transport) StartShard(ctx context.Context, req *transport.StartShardRequest) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.StartShardRequest{
		ShardId:   req.ShardID,
		ReplicaId: req.ReplicaID,
		Members:   req.Members,
		Join:      req.Join,
	})
	if err != nil {
		return &transport.RequestError{Method: "StartShard", Err: err}
	}

	_, err = t.call(ctx, "admin.StartShard", payload)
	if err != nil {
		return err
	}
	return nil
}

// StopShard stops the Raft group for the given shard.
func (t *Transport) StopShard(ctx context.Context, shardID uint64) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.StopShardRequest{
		ShardId: shardID,
	})
	if err != nil {
		return &transport.RequestError{Method: "StopShard", Err: err}
	}

	_, err = t.call(ctx, "admin.StopShard", payload)
	if err != nil {
		return err
	}
	return nil
}

// GetShardState returns the Raft state for a shard.
func (t *Transport) GetShardState(ctx context.Context, shardID uint64) (*transport.ShardStateResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.GetShardStateRequest{
		ShardId: shardID,
	})
	if err != nil {
		return nil, &transport.RequestError{Method: "GetShardState", Err: err}
	}

	respPayload, err := t.call(ctx, "admin.GetShardState", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.ShardStateResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "GetShardState", Err: err}
	}

	return &transport.ShardStateResponse{
		ShardID:           resp.GetShardId(),
		ConfigChangeIndex: resp.GetConfigChangeIndex(),
		Term:              resp.GetTerm(),
		LeaderID:          resp.GetLeaderId(),
		HasLeader:         resp.GetHasLeader(),
	}, nil
}

// GetTopology returns the full cluster topology.
func (t *Transport) GetTopology(ctx context.Context) (*transport.TopologyResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	respPayload, err := t.call(ctx, "admin.GetTopology", nil)
	if err != nil {
		return nil, err
	}

	var resp pb.TopologyResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "GetTopology", Err: err}
	}

	shards := make([]transport.ShardInfo, 0, len(resp.GetShards()))
	for _, si := range resp.GetShards() {
		shards = append(shards, transport.ShardInfo{
			ShardID:   si.GetShardId(),
			ReplicaID: si.GetReplicaId(),
			IsLeader:  si.GetIsLeader(),
			LeaderID:  si.GetLeaderId(),
			Nodes:     si.GetNodes(),
		})
	}

	return &transport.TopologyResponse{
		NodeID:      resp.GetNodeId(),
		RaftAddress: resp.GetRaftAddress(),
		ShardCount:  int(resp.GetShardCount()),
		Shards:      shards,
	}, nil
}

// ReplicaStates implements transport.AdminClient.
func (t *Transport) ReplicaStates(ctx context.Context, shardID uint64) (*transport.ReplicaStatesResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.GetReplicaStatesRequest{ShardId: shardID})
	if err != nil {
		return nil, &transport.RequestError{Method: "ReplicaStates", Err: err}
	}
	respPayload, err := t.call(ctx, "admin.GetReplicaStates", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.ReplicaStatesResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "ReplicaStates", Err: err}
	}
	return replicaconv.FromProto(&resp), nil
}

// MintJoinToken mints a single-use, identity-bound member-side CSR join
// token. Implements transport.ClusterJoinTokenMinter.
func (t *Transport) MintJoinToken(ctx context.Context, req *transport.MintJoinTokenRequest) (*transport.MintJoinTokenResponse, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	if req == nil {
		return nil, &transport.RequestError{Method: "MintJoinToken", Err: &transport.NilRequestError{}}
	}
	// The mark goes only to a server that lists system-node-record as active:
	// another would drop it.
	if err := systemnodesend.Require(ctx, "MintJoinToken", req.SystemNode, t.Capabilities, permissionDeniedStatus); err != nil {
		return nil, err
	}

	payload, err := proto.Marshal(&pb.MintJoinTokenRequest{
		NodeId:     req.NodeID,
		TtlSeconds: req.TTLSeconds,
		SystemNode: req.SystemNode,
	})
	if err != nil {
		return nil, &transport.RequestError{Method: "MintJoinToken", Err: err}
	}

	respPayload, err := t.call(ctx, "admin.MintJoinToken", payload)
	if err != nil {
		return nil, err
	}

	var resp pb.MintJoinTokenResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "MintJoinToken", Err: err}
	}
	expiresAt, err := time.Parse(time.RFC3339, resp.GetExpiresAt())
	if err != nil {
		return nil, &transport.RequestError{Method: "MintJoinToken", Err: err}
	}
	return &transport.MintJoinTokenResponse{
		Token:     resp.GetToken(),
		ExpiresAt: expiresAt,
	}, nil
}

var _ transport.ClusterJoinTokenMinter = (*Transport)(nil)

// AddObserverMember adds a new replica to the specified shard as a
// non-voting observer rather than a voter. Implements
// transport.ObserverMemberAdder.
func (t *Transport) AddObserverMember(ctx context.Context, shardID, replicaID uint64, raftAddr, identity string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.AddObserverMemberRequest{
		ShardId:        shardID,
		ReplicaId:      replicaID,
		RaftAddress:    raftAddr,
		MemberIdentity: identity,
	})
	if err != nil {
		return &transport.RequestError{Method: "AddObserverMember", Err: err}
	}

	_, err = t.call(ctx, "admin.AddObserverMember", payload)
	return err
}

var _ transport.ObserverMemberAdder = (*Transport)(nil)

// TransferLeadership hands shardID's leadership to replicaID and returns once
// it leads. Implements transport.LeaderTransferrer.
func (t *Transport) TransferLeadership(ctx context.Context, shardID, replicaID uint64) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.TransferLeadershipRequest{
		ShardId:   shardID,
		ReplicaId: replicaID,
	})
	if err != nil {
		return &transport.RequestError{Method: "TransferLeadership", Err: err}
	}

	_, err = t.call(ctx, "admin.TransferLeadership", payload)
	return err
}

var _ transport.LeaderTransferrer = (*Transport)(nil)

// ListPendingJoinRequests lists tokenless member-side CSR join requests
// awaiting an operator's decision. Implements transport.JoinRequestReviewer.
func (t *Transport) ListPendingJoinRequests(ctx context.Context) ([]*transport.PendingJoinRequest, error) {
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}

	respPayload, err := t.call(ctx, "admin.ListPendingJoinRequests", nil)
	if err != nil {
		return nil, err
	}
	var resp pb.ListPendingJoinRequestsResponse
	if err := proto.Unmarshal(respPayload, &resp); err != nil {
		return nil, &transport.RequestError{Method: "ListPendingJoinRequests", Err: err}
	}

	out := make([]*transport.PendingJoinRequest, 0, len(resp.GetRequests()))
	for _, r := range resp.GetRequests() {
		submittedAt, err := time.Parse(time.RFC3339, r.GetSubmittedAt())
		if err != nil {
			return nil, &transport.RequestError{Method: "ListPendingJoinRequests", Err: err}
		}
		expiresAt, err := time.Parse(time.RFC3339, r.GetExpiresAt())
		if err != nil {
			return nil, &transport.RequestError{Method: "ListPendingJoinRequests", Err: err}
		}
		out = append(out, &transport.PendingJoinRequest{
			ID:          r.GetId(),
			NodeURI:     r.GetNodeUri(),
			ReplicaID:   r.GetReplicaId(),
			Features:    r.GetFeatures(),
			SubmittedAt: submittedAt,
			ExpiresAt:   expiresAt,
		})
	}
	return out, nil
}

// ApproveJoinRequest binds id's queued CSR to an operator-chosen node
// identity. Implements transport.JoinRequestReviewer.
func (t *Transport) ApproveJoinRequest(ctx context.Context, id, nodeID string, systemNode bool) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}
	if err := systemnodesend.Require(ctx, "ApproveJoinRequest", systemNode, t.Capabilities, permissionDeniedStatus); err != nil {
		return err
	}

	payload, err := proto.Marshal(&pb.ApproveJoinRequestRequest{Id: id, NodeId: nodeID, SystemNode: systemNode})
	if err != nil {
		return &transport.RequestError{Method: "ApproveJoinRequest", Err: err}
	}
	_, err = t.call(ctx, "admin.ApproveJoinRequest", payload)
	return err
}

// RejectJoinRequest records a terminal refusal of id's queued CSR.
// Implements transport.JoinRequestReviewer.
func (t *Transport) RejectJoinRequest(ctx context.Context, id, reason string) error {
	if t.closed.Load() {
		return &transport.ClosedError{}
	}

	payload, err := proto.Marshal(&pb.RejectJoinRequestRequest{Id: id, Reason: reason})
	if err != nil {
		return &transport.RequestError{Method: "RejectJoinRequest", Err: err}
	}
	_, err = t.call(ctx, "admin.RejectJoinRequest", payload)
	return err
}

var _ transport.JoinRequestReviewer = (*Transport)(nil)

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

// callContext derives the per-call context for a unary QUIC RPC. When the
// configured timeout is positive it bounds the call's round-trip (stream
// open, request write, and response read) with context.WithTimeout,
// mirroring the REST transport's http.Client.Timeout. When the timeout is
// zero the context is returned unchanged with a no-op cancel, preserving
// the existing no-timeout behavior. Long-lived server-streaming RPCs (such
// as Watch) deliberately bypass this helper so they remain unbounded.
func (t *Transport) callContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if t.config.Timeout > 0 {
		return context.WithTimeout(ctx, t.config.Timeout)
	}
	return ctx, func() {}
}

// call opens a bidirectional QUIC stream, writes a wire-protocol request
// frame, reads the response frame, and maps non-OK status codes to SDK
// error types. Each RPC uses a dedicated stream that is closed after the
// response is read.
//
// The stream's write side is NOT closed until after ReadResponse returns --
// the deferred Close is the only close -- so its FIN is this client's
// acknowledgement that the response arrived, which the server waits for
// before it can close the connection during a system-scope migration's
// recycle (go-qrdb#550). See wire.ProtocolV3.
// callWithSecret is call for a request whose payload carries the SO PIN in
// its so_pin field: the payload is wiped once the call returns, sent or not.
// The PIN string the message was built from cannot be wiped; this removes the
// one byte copy the SDK owns.
func (t *Transport) callWithSecret(ctx context.Context, method string, payload []byte) ([]byte, error) {
	defer secure.Wipe(payload)
	if t.closed.Load() {
		return nil, &transport.ClosedError{}
	}
	return t.call(ctx, method, payload)
}

func (t *Transport) call(ctx context.Context, method string, payload []byte) ([]byte, error) {
	ctx, cancel := t.callContext(ctx)
	defer cancel()

	if t.send != nil {
		return t.sendFrame(ctx, method, payload)
	}
	if t.conn == nil {
		return nil, t.notConnected()
	}

	stream, err := t.conn.OpenStreamSync(ctx)
	if err != nil {
		return nil, &streamError{Err: err}
	}
	defer stream.Close()

	// OpenStreamSync only used ctx to establish the stream. Bound the reads
	// and writes on it by ctx too, so a server that never answers cannot hold
	// the caller past its deadline or its cancellation: the deadline is set on
	// the stream, and cancellation resets both directions, which also ends the
	// server's wait for this client's acknowledgement at once. stopCancel is
	// deferred after stream.Close, so it runs first and a context canceled
	// after the call returns cannot reset a stream that already finished.
	if deadline, ok := ctx.Deadline(); ok {
		_ = stream.SetDeadline(deadline)
	}
	stopCancel := context.AfterFunc(ctx, func() {
		stream.CancelRead(0)
		stream.CancelWrite(0)
	})
	defer stopCancel()

	reqID := t.requestID.Add(1)

	if err := wire.WriteRequest(stream, method, t.database, reqID, payload); err != nil {
		stream.CancelWrite(0)
		return nil, &transport.RequestError{Method: method, Err: callContextError(ctx, err)}
	}

	_, statusCode, respPayload, err := wire.ReadResponse(stream)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: callContextError(ctx, err)}
	}

	if statusCode != wire.StatusOK {
		return nil, mapWireError(method, statusCode, respPayload)
	}

	return respPayload, nil
}

// notConnected is the refusal of a call or a watch on a transport that has no
// connection because Connect has not succeeded.
func (t *Transport) notConnected() error {
	return &transport.ConnectionError{Address: t.config.Address, Err: &notConnectedError{}}
}

// sendFrame hands the request frame to the transport's FrameSender and maps
// the answer as call maps the frame a connection reads.
func (t *Transport) sendFrame(ctx context.Context, method string, payload []byte) ([]byte, error) {
	status, body, err := t.send(ctx, method, t.database, payload)
	if err != nil {
		return nil, &transport.RequestError{Method: method, Err: callContextError(ctx, err)}
	}
	if status != wire.StatusOK {
		return nil, mapWireError(method, status, body)
	}
	return body, nil
}

// callContextError reports err as the context's own error when the context is
// what ended the stream operation, so a caller's errors.Is(err,
// context.DeadlineExceeded) or context.Canceled holds on this transport as it
// does on the others. The stream deadline and the context's timer are set from
// the same instant but fire independently, so a stream timeout on a context
// with a deadline is the deadline even if the context's timer has not fired
// yet.
func callContextError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	var netErr net.Error
	if _, ok := ctx.Deadline(); ok && errors.As(err, &netErr) && netErr.Timeout() {
		return context.DeadlineExceeded
	}
	return err
}

// buildTLSConfig constructs the TLS configuration from the transport
// config. QUIC always requires TLS; ALPN offers wire.Protocols, the frame
// protocols this release speaks, current first.
func (t *Transport) buildTLSConfig() (*tls.Config, error) {
	return transport.BuildTLSConfig(transport.TLSBuildOptions{
		Custom:     t.config.TLSConfig,
		Enabled:    true,
		CAFile:     t.config.TLSCAFile,
		CertFile:   t.config.TLSCertFile,
		KeyFile:    t.config.TLSKeyFile,
		ServerName: t.config.TLSServerName,
		NextProtos: wire.Protocols(),
	})
}

// typedWireErrors are the wire statuses this client reconstitutes into a TYPED
// SDK error rather than into a generic request error.
//
// A map of constructors rather than a switch: adding a typed reconstitution is
// one row, and every status NOT listed falls through to the generic error by
// construction — which is exactly the behaviour a client built before a status
// existed has to show when a newer server sends it.
//
// Both entries mirror the gRPC transport's mapGRPCError, including its guess:
// a bare NotFound says the subject is absent but not WHICH subject, so the
// shared mapper reconstitutes the key flavour and the call-site mappers below
// override it where the subject is known. That is the same division of labour
// mapUserNotFound and mapLeaseAbsent have on gRPC.
var typedWireErrors = map[uint16]func(msg string) error{
	// The node is healthy and does not implement this verb — an opcode its
	// state machine has no handler for, a subsystem it was constructed
	// without, or a method this server build does not register at all.
	// Reconstituting the typed error here is what lets a consumer degrade
	// gracefully over QUIC exactly as it can embedded, over gRPC and over
	// unix, instead of matching message text (go-qrdb#141).
	//
	// This mirrors mapGRPCError's codes.Unimplemented case exactly, including
	// its conflation of the two: gRPC returns Unimplemented both for a
	// capability refusal and for an unregistered method, and a
	// GuardedKVClient talking to an older server that does not carry the verbs
	// needs precisely that answer — "this node cannot do that" — not a generic
	// request failure it might retry forever (go-qrdb#124).
	wire.StatusUnimplemented: func(msg string) error {
		return &transport.CapabilityUnsupportedError{Message: msg}
	},

	// This case REPLACES a strings.Contains(msg, "key not found") test that
	// ran under StatusError, because the wire had no not-found status and the
	// message was the only signal left. That is the fail-open classification
	// go-qrdb#289 exists to delete: a transport failure whose text happened to
	// contain the phrase read as absence. The server now says which condition
	// it is and the client no longer reads the prose.
	wire.StatusNotFound: func(msg string) error {
		return &transport.KeyNotFoundError{Key: msg}
	},
}

// wireStatusPrefixes label the generic request error with the condition the
// server named, so a client log says which of the seventeen it was instead of
// repeating the server's sentence with no classification attached.
//
// StatusUnavailable's label used to read "barrier sealed", which was true of
// the only condition that produced it when it was written and wrong for the
// four that produce it now — a closed store, a drain, a non-leader and an
// exhausted cluster all arrive here.
var wireStatusPrefixes = map[uint16]string{
	wire.StatusUnauthenticated:    "unauthenticated: ",
	wire.StatusPermissionDenied:   "permission denied: ",
	wire.StatusUnavailable:        "unavailable: ",
	wire.StatusInvalidArgument:    "invalid argument: ",
	wire.StatusAlreadyExists:      "already exists: ",
	wire.StatusFailedPrecondition: "failed precondition: ",
	wire.StatusResourceExhausted:  "resource exhausted: ",
	wire.StatusAborted:            "aborted: ",
	wire.StatusOutOfRange:         "out of range: ",
	wire.StatusCanceled:           "canceled: ",
	wire.StatusDataLoss:           "data loss: ",
	wire.StatusDeadlineExceeded:   "deadline exceeded: ",
	wire.StatusUnknown:            "unknown: ",
}

// mapWireError translates a QUIC wire status code and error frame body into
// the appropriate SDK transport error type.
//
// The body is a wire.ErrorPayload. A structured refusal in its Info that this
// client decodes (transport.RefusalError) becomes the typed error; otherwise
// the frame's status alone classifies the failure. A body that does not decode is
// reported as such on a RequestError carrying the status, rather than shown to
// the caller as if it were the server's message.
//
// A status this build does not recognise — a newer server's — keeps its
// number on the RequestError and its message unprefixed, so it degrades to the
// generic failure this client would have reported anyway and never to a
// misclassification.
func mapWireError(method string, statusCode uint16, payload []byte) error {
	decoded, err := wire.DecodeErrorPayload(payload)
	if err != nil {
		return &transport.RequestError{Method: method, StatusCode: int(statusCode), Err: err}
	}
	msg := decoded.Message
	if statusCode == wire.StatusUnavailable && decoded.Info.Sealed() {
		return &transport.BarrierSealedError{Message: msg}
	}

	var reason string
	var md map[string]string
	if info := decoded.Info; info != nil && info.Domain == transport.RefusalDomain {
		reason, md = info.Reason, info.Metadata
	}
	typed := transport.RefusalError(reason, md)
	if build, ok := typedWireErrors[statusCode]; ok && typed == nil {
		return build(msg)
	}
	if typed == nil {
		typed = errors.New(wireStatusPrefixes[statusCode] + msg)
	}

	reqErr := &transport.RequestError{
		Method:     method,
		StatusCode: int(statusCode),
		Err:        typed,
	}
	if decoded.HasRetryAfter {
		reqErr.RetryAfter = decoded.RetryAfter
	}
	reqErr.Reason = reason
	reqErr.Metadata = md
	return reqErr
}

// isWireNotFound reports whether err is the not-found the shared mapper
// reconstitutes from wire.StatusNotFound.
//
// The call-site mappers below ask this and then rebuild the error around the
// subject THEY named, so the typed error carries which user or which lease was
// missing rather than a descriptor parsed back out of the server's prose.
func isWireNotFound(err error) bool {
	var knf *transport.KeyNotFoundError
	return errors.As(err, &knf)
}

// isWireOutOfRange reports whether err is the request error the shared mapper
// builds from wire.StatusOutOfRange, the server's class for a revision below
// the compaction floor and nothing else, as 416 is on REST.
func isWireOutOfRange(err error) bool {
	var re *transport.RequestError
	return errors.As(err, &re) && re.StatusCode == int(wire.StatusOutOfRange)
}

// requireTLS refuses a request carrying a barrier secret when the configured
// address names the plaintext http:// scheme explicitly, before the request is
// built. QUIC itself always runs over TLS; an http:// address is the caller
// asking for plaintext, so a secret is never sent to it.
func (t *Transport) requireTLS(req transport.BarrierSecretCarrier) error {
	return transport.RequireTLSForBarrierSecret("quic", !transport.IsHTTP(t.config.Address), req)
}

// resolveSOPIN is transport.ResolveSOPIN, refusing a PIN -- the request's own
// or one bound by transport.WithSOPIN -- when the configured address names the
// plaintext http:// scheme explicitly.
func (t *Transport) resolveSOPIN(ctx context.Context, method string, explicit transport.Secret) (transport.Secret, error) {
	pin, err := transport.ResolveSOPIN(ctx, method, explicit)
	if err != nil {
		return nil, err
	}
	if len(pin) != 0 && transport.IsHTTP(t.config.Address) {
		pin.Wipe()
		return nil, &transport.SOPINRequiresTLSError{Transport: "quic"}
	}
	return pin, nil
}

// stripScheme removes http:// or https:// prefixes from addresses so
// that QUIC DialAddr receives a bare host:port.
func stripScheme(addr string) string {
	addr = strings.TrimPrefix(addr, "https://")
	addr = strings.TrimPrefix(addr, "http://")
	return addr
}
