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

package quic

import (
	"context"
	"crypto"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"time"

	quicgo "github.com/quic-go/quic-go"

	"github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/auth/forward"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster"
	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/quiclink"
	"github.com/jeremyhahn/go-qrdb/pkg/release"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	"github.com/jeremyhahn/go-qrdb/pkg/tlsconfig"
)

// WithReplicaForwarding makes this listener forward a request it refuses
// because the node holds no replica of the database to a node that does, on
// the caller's behalf (docs/replica-forwarding), as a wire.MethodOnBehalf
// request. Without it the listener answers the refusal. The watch stream is
// never forwarded.
func WithReplicaForwarding(cfg replicaforward.Config) ServerOption {
	return func(s *Server) {
		c := cfg
		s.replicaForwarding = &c
	}
}

// FrameForwarder forwards a QUIC request frame a node refused with
// NotAReplica to a replica, carrying a signed assertion of the caller, and
// returns the replica's answer frame. A QUIC listener forwards with one, and
// the embedded transport forwards its calls with the node's (docs/replica-
// forwarding: embedded forwards over QUIC). It is safe for concurrent use.
//
// Every frame goes over one quiclink endpoint, which keeps the connection to
// each target; the forwarder holds none itself.
type FrameForwarder struct {
	cfg     replicaforward.Config
	key     crypto.Signer
	nodeID  string
	nodeTLS *tls.Config

	// link and udp, the endpoint and its socket, are made at the first
	// forward and closed with the forwarder.
	mu     sync.Mutex
	link   *quiclink.Endpoint
	udp    *net.UDPConn
	closed bool
}

const (
	// forwardKeepAlive paces the keep-alives on a target's connection.
	forwardKeepAlive = time.Second
	// forwardIdleTimeout ends the connection to a target that fell silent. It
	// bounds how long a dead target's connection is still used.
	forwardIdleTimeout = 5 * time.Second
)

// NewFrameForwarder returns a forwarder for the node whose TLS identity is
// nodeTLS: its certificate is the client certificate a forward presents and
// its key signs the caller assertion.
func NewFrameForwarder(cfg replicaforward.Config, nodeTLS *tls.Config) *FrameForwarder {
	key, nodeID := forward.NodeIdentity(nodeTLS)
	return &FrameForwarder{cfg: cfg, key: key, nodeID: nodeID, nodeTLS: nodeTLS}
}

// endpoint returns the endpoint every forward goes over, making it and its
// socket at the first call.
func (f *FrameForwarder) endpoint() (*quiclink.Endpoint, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		return nil, errForwarderClosed
	}
	if f.link != nil {
		return f.link, nil
	}
	client := &tlsconfig.ClientOptions{
		RootCAs:              f.cfg.RootCAs,
		GetClientCertificate: f.nodeTLS.GetClientCertificate,
		NextProtos:           wire.Protocols(),
	}
	if client.GetClientCertificate == nil && len(f.nodeTLS.Certificates) > 0 {
		client.Certificate = &f.nodeTLS.Certificates[0]
	}
	tlsEndpoint, err := tlsconfig.QUIC(tlsconfig.QUICOptions{Client: client})
	if err != nil {
		return nil, fmt.Errorf("replica forwarding: TLS: %w", err)
	}
	udp, err := net.ListenUDP("udp", nil)
	if err != nil {
		return nil, fmt.Errorf("replica forwarding: socket: %w", err)
	}
	link, err := quiclink.New(quiclink.Config{
		PacketConn: udp,
		TLS:        tlsEndpoint,
		// The handshake verified the target's certificate against RootCAs
		// and the address dialled; nothing more is asked of a target.
		Authorize:   func(context.Context, *quiclink.Peer, []*x509.Certificate) error { return nil },
		KeepAlive:   forwardKeepAlive,
		IdleTimeout: forwardIdleTimeout,
	})
	if err != nil {
		_ = udp.Close()
		return nil, fmt.Errorf("replica forwarding: endpoint: %w", err)
	}
	f.link, f.udp = link, udp
	return link, nil
}

// Close closes the endpoint, every target's connection with it, and its
// socket; a forward after Close is never sent.
func (f *FrameForwarder) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	if f.link == nil {
		return
	}
	_ = f.link.Close()
	_ = f.udp.Close()
	f.link, f.udp = nil, nil
}

// Forward forwards method on database with payload, as caller, after this
// node refused it with refusal, and returns the status and payload of the
// frame a replica answered. It returns false when no replica served it -- no
// caller, no signing identity, no target -- and the caller is then answered
// the refusal, never a local answer. A failure after the request reached a
// replica is that failure's frame.
func (f *FrameForwarder) Forward(ctx context.Context, caller *auth.Identity, method, database string, payload []byte, refusal *placement.NotAReplicaError) (uint16, []byte, bool) {
	assertion, sig, err := forward.SignCaller(caller, forward.RPCBinding("quic", method, payload), f.key, f.nodeID, time.Now())
	if err != nil {
		slog.Warn("replicaforward: not forwarded", "protocol", cluster.APIProtocolQUIC, "tenant", refusal.TenantID, "database", refusal.Database, "error", err)
		return 0, nil, false
	}
	envelope, err := wire.EncodeOnBehalf(wire.OnBehalf{Method: method, Assertion: assertion, Signature: sig, Payload: payload})
	if err != nil {
		return 0, nil, false
	}

	var (
		status uint16
		body   []byte
	)
	send := func(ctx context.Context, t replicaforward.Target) (replicaforward.Result, error) {
		stream, err := f.stream(ctx, t.Endpoint)
		if err != nil {
			var refused *clusterkeys.WireVersionError
			if errors.As(err, &refused) {
				return replicaforward.Result{}, refused
			}
			return replicaforward.Result{Outcome: replicaforward.Unreachable}, nil
		}
		st, b, err := exchange(ctx, stream, t.Endpoint, database, envelope)
		if err != nil {
			return replicaforward.Result{}, err
		}
		if res, refused := classifyQUICAnswer(st, b); refused {
			return res, nil
		}
		status, body = st, b
		return replicaforward.Result{Outcome: replicaforward.Served}, nil
	}

	ctx, cancel := context.WithTimeout(ctx, f.cfg.ForwardTimeout())
	defer cancel()
	if _, ferr := f.cfg.Locator.Forward(ctx, refusal, cluster.APIProtocolQUIC, send); ferr != nil {
		var sendErr *replicaforward.SendError
		if errors.As(ferr, &sendErr) || isOwnerUnavailable(ferr) {
			st, b := mapServiceError(ferr)
			return st, b, true
		}
		return 0, nil, false
	}
	return status, body, true
}

// ForwardToLeader sends method/payload, unchanged, to the leader at
// leaderAddr of the shard that refused it. Unlike Forward it is not a
// placement-based retry across a replica set -- a leader is one node, not a
// set to retry across -- it is the single hop a leader-only write's own
// refusal (see service.LeaderAddress) already names by address. It resolves
// that address through the SAME member records Forward's Locator reads, signs
// the identical on-behalf assertion, and relays the leader's answer.
// forwarded is false whenever the write was not sent -- the leader could not
// be resolved, or no stream to it opened -- and the caller falls back to its
// own refusal. Once the stream is open the leader may have applied the write,
// so a failure from there on is that failure's frame, unavailable or deadline
// exceeded, and never the refusal, which would invite sending it again.
func (f *FrameForwarder) ForwardToLeader(ctx context.Context, caller *auth.Identity, method, database string, payload []byte, leaderAddr string) (uint16, []byte, bool) {
	if leaderAddr == "" {
		slog.Warn("admin forwarding: refusal names no leader", "method", method)
		return 0, nil, false
	}
	// The deadline covers the leader lookup too: it reads the member
	// records from the system shard, and a read that does not complete
	// would otherwise hold this handler -- and the caller -- open with no
	// bound at all.
	fctx, cancel := context.WithTimeout(ctx, f.cfg.ForwardTimeout())
	defer cancel()
	member, found, err := f.cfg.Locator.MemberByAddress(fctx, leaderAddr)
	if err != nil || !found {
		slog.Warn("admin forwarding: leader not found in member records", "leader_raft_addr", leaderAddr, "error", err)
		return 0, nil, false
	}
	endpoint, ok := member.APIEndpoint(cluster.APIProtocolQUIC)
	if !ok || endpoint == "" {
		slog.Warn("admin forwarding: leader advertises no QUIC endpoint", "leader_raft_addr", leaderAddr)
		return 0, nil, false
	}
	assertion, sig, err := forward.SignCaller(caller, forward.RPCBinding("quic", method, payload), f.key, f.nodeID, time.Now())
	if err != nil {
		slog.Warn("admin forwarding: not forwarded", "protocol", cluster.APIProtocolQUIC, "leader_raft_addr", leaderAddr, "error", err)
		return 0, nil, false
	}
	envelope, err := wire.EncodeOnBehalf(wire.OnBehalf{Method: method, Assertion: assertion, Signature: sig, Payload: payload})
	if err != nil {
		slog.Warn("admin forwarding: not forwarded", "leader_raft_addr", leaderAddr, "error", err)
		return 0, nil, false
	}

	stream, err := f.stream(fctx, endpoint)
	if err != nil {
		slog.Warn("admin forwarding: could not connect to leader", "leader_raft_addr", leaderAddr, "endpoint", endpoint, "error", err)
		return 0, nil, false
	}
	st, b, err := exchange(fctx, stream, endpoint, database, envelope)
	if err != nil {
		slog.Warn("admin forwarding: the leader's answer was lost", "leader_raft_addr", leaderAddr, "endpoint", endpoint, "error", err)
		st, b = mapServiceError(err)
	}
	return st, b, true
}

// exchange sends envelope on stream, an open stream to endpoint, and returns
// the status and payload of the answer. Any failure is a
// *replicaforward.SendError: the target may have applied the request.
func exchange(ctx context.Context, stream *quiclink.Stream, endpoint, database string, envelope []byte) (uint16, []byte, error) {
	if dl, ok := ctx.Deadline(); ok {
		_ = stream.SetReadDeadline(dl)
		_ = stream.SetWriteDeadline(dl)
	}
	if err := wire.WriteRequest(stream, wire.MethodOnBehalf, database, 1, envelope); err != nil {
		stream.CancelRead(0)
		stream.CancelWrite(0)
		return 0, nil, sendFailure(ctx, endpoint, err)
	}
	_, st, b, err := wire.ReadResponse(stream)
	// Closing the write side after reading the whole frame is this
	// protocol's acknowledgement that the answer arrived.
	_ = stream.Close()
	// Nothing after the frame is read; a stream read neither to its end nor
	// cancelled would stay with the connection.
	stream.CancelRead(0)
	if err != nil {
		return 0, nil, sendFailure(ctx, endpoint, err)
	}
	return st, b, nil
}

// sendFailure is err, met after the request to endpoint may have been sent. A
// stream reports the deadline exchange set on it as os.ErrDeadlineExceeded,
// and can do so just before ctx's own timer fires; either is the forward's
// deadline, so the error carries context.DeadlineExceeded and is answered as
// deadline exceeded.
func sendFailure(ctx context.Context, endpoint string, err error) *replicaforward.SendError {
	if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
		err = fmt.Errorf("%w: %w", context.DeadlineExceeded, err)
	}
	return &replicaforward.SendError{Protocol: cluster.APIProtocolQUIC, Target: endpoint, Err: err}
}

// errForwarderClosed is the failure of a forward after Close.
var errForwarderClosed = errors.New("replica forwarding: forwarder closed")

// stream opens a request stream to target on the connection the endpoint
// keeps for it. It returns an error when none could be opened: the request
// then never left this node. A connection that ended before the stream was
// open carried nothing of this request, so it is replaced once.
func (f *FrameForwarder) stream(ctx context.Context, target string) (*quiclink.Stream, error) {
	link, err := f.endpoint()
	if err != nil {
		return nil, err
	}
	s, err := f.open(ctx, link, target)
	var ended *streamOpenError
	if errors.As(err, &ended) && ctx.Err() == nil {
		return f.open(ctx, link, target)
	}
	return s, err
}

// streamOpenError is a connection that was made and opened no stream.
type streamOpenError struct{ err error }

func (e *streamOpenError) Error() string {
	return "replica forwarding: open stream: " + e.err.Error()
}
func (e *streamOpenError) Unwrap() error { return e.err }

// open opens a stream to target, connecting to it when the endpoint keeps no
// connection. Connecting has the connection budget (Config.ConnectTimeout), so
// a target that never answers the handshake leaves time for the one retry;
// until then the endpoint repeats a handshake that fails, as a restarting or
// loaded target's does. A target with no wire version in common is final, a
// *clusterkeys.WireVersionError.
func (f *FrameForwarder) open(ctx context.Context, link *quiclink.Endpoint, target string) (*quiclink.Stream, error) {
	dctx, cancel := context.WithTimeout(ctx, f.cfg.ConnectTimeout())
	defer cancel()
	peer, err := link.Dial(dctx, target)
	if err != nil {
		if refused := alpnRefusal(err, wire.Protocols()); refused != nil {
			slog.Warn("replica forwarding: peer refused every QUIC wire version this node offers",
				"endpoint", target, "error", refused.Error())
			return nil, refused
		}
		return nil, err
	}
	s, err := peer.OpenPlainStream(ctx)
	if err != nil {
		return nil, &streamOpenError{err: err}
	}
	return s, nil
}

// quicNoApplicationProtocol is the QUIC transport error a TLS
// no_application_protocol alert (120) becomes: 0x100 + 120 (RFC 9001
// section 4.8).
const quicNoApplicationProtocol = quicgo.TransportErrorCode(0x100 + 120)

// alpnRefusal maps a handshake that the peer ended with the
// no_application_protocol alert to the typed wire-version refusal (SPEC row
// rolling-upgrades clause (3)), channel "quic", naming the identifiers this
// node offered and its release. The alert names neither the peer's
// identifiers nor its release, so both stay empty. Any other error is nil.
func alpnRefusal(err error, offered []string) *clusterkeys.WireVersionError {
	var te *quicgo.TransportError
	if !errors.As(err, &te) || te.ErrorCode != quicNoApplicationProtocol {
		return nil
	}
	return &clusterkeys.WireVersionError{
		Channel: "quic",
		Local:   release.Version(),
		Offered: append([]string(nil), offered...),
	}
}

// classifyQUICAnswer reports whether a replica's answer frame is a replica
// refusal -- it holds no replica either, or is a follower refusing the
// write. Any other frame is the caller's answer.
func classifyQUICAnswer(status uint16, body []byte) (replicaforward.Result, bool) {
	if status != wire.StatusUnavailable {
		return replicaforward.Result{}, false
	}
	p, err := wire.DecodeErrorPayload(body)
	if err != nil || p.Info == nil || p.Info.Domain != replicaforward.ErrorDomain {
		return replicaforward.Result{}, false
	}
	switch p.Info.Reason {
	case replicaforward.ReasonNotAReplica:
		return replicaforward.Result{Outcome: replicaforward.NotAReplica}, true
	case replicaforward.ReasonNotLeader:
		return replicaforward.Result{Outcome: replicaforward.NotLeader, LeaderRaftAddr: replicaforward.LeaderRaftAddr(p.Info.Metadata)}, true
	}
	return replicaforward.Result{}, false
}

// isOwnerUnavailable reports whether err, a failed forward, is a local
// binding's owner that did not serve: answered as itself, naming the owner,
// rather than as the refusal that started the forward.
func isOwnerUnavailable(err error) bool {
	var ownerErr *database.BindingOwnerUnavailableError
	return errors.As(err, &ownerErr)
}
