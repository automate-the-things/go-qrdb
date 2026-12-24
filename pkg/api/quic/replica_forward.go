// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package quic

import (
	"context"
	"crypto"
	"crypto/tls"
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
type FrameForwarder struct {
	cfg       replicaforward.Config
	key       crypto.Signer
	nodeID    string
	clientTLS *tls.Config
	transport *quicgo.Config

	// conns holds one connection per target endpoint, opened on first use
	// and closed with the listener.
	mu     sync.Mutex
	conns  map[string]*targetConn
	closed bool
}

// targetConn is a connection to one target over a UDP socket of its own,
// CONNECTED to the target: the kernel then reports an ICMP port-unreachable
// for it, so a target whose process died fails the next keep-alive and
// closes the connection, and the next forward dials -- and is refused at
// once -- rather than writing a request into a connection nobody answers.
type targetConn struct {
	conn *quicgo.Conn
	tr   *quicgo.Transport
	udp  *net.UDPConn
}

// close closes the connection and its socket.
func (c *targetConn) close(reason string) {
	_ = c.conn.CloseWithError(0, reason)
	_ = c.tr.Close()
	_ = c.udp.Close()
}

// forwardKeepAlive paces keep-alives on a target connection; it bounds how
// long a dead target's connection stays cached.
const forwardKeepAlive = time.Second

// connectedPacketConn presents a UDP socket connected to one peer as the
// net.PacketConn quic-go reads and writes. A connected socket refuses a
// write that names a destination, so WriteTo writes to the peer it is
// connected to; and it is deliberately not a *net.UDPConn, which quic-go
// would drive through ReadMsgUDP/WriteMsgUDP with explicit addresses. A read
// returns the ICMP refusal the kernel reports for the peer, which ends the
// transport and every connection on it.
type connectedPacketConn struct {
	udp *net.UDPConn
}

func (c connectedPacketConn) ReadFrom(p []byte) (int, net.Addr, error) {
	n, err := c.udp.Read(p)
	return n, c.udp.RemoteAddr(), err
}

func (c connectedPacketConn) WriteTo(p []byte, _ net.Addr) (int, error) { return c.udp.Write(p) }
func (c connectedPacketConn) Close() error                              { return c.udp.Close() }
func (c connectedPacketConn) LocalAddr() net.Addr                       { return c.udp.LocalAddr() }
func (c connectedPacketConn) SetDeadline(t time.Time) error             { return c.udp.SetDeadline(t) }
func (c connectedPacketConn) SetReadDeadline(t time.Time) error         { return c.udp.SetReadDeadline(t) }
func (c connectedPacketConn) SetWriteDeadline(t time.Time) error        { return c.udp.SetWriteDeadline(t) }

// NewFrameForwarder returns a forwarder for the node whose TLS identity is
// nodeTLS: its certificate is the client certificate a forward presents and
// its key signs the caller assertion.
func NewFrameForwarder(cfg replicaforward.Config, nodeTLS *tls.Config) *FrameForwarder {
	key, nodeID := forward.NodeIdentity(nodeTLS)
	opts := tlsconfig.ClientOptions{RootCAs: cfg.RootCAs, GetClientCertificate: nodeTLS.GetClientCertificate, NextProtos: wire.Protocols()}
	if opts.GetClientCertificate == nil && len(nodeTLS.Certificates) > 0 {
		// The first, whose key signs the assertion: the target checks the
		// signature against the certificate presented here.
		opts.Certificate = &nodeTLS.Certificates[0]
	}
	endpoint, err := tlsconfig.QUIC(tlsconfig.QUICOptions{
		Client:    &opts,
		Transport: &quicgo.Config{MaxIdleTimeout: 30 * time.Second, KeepAlivePeriod: forwardKeepAlive},
	})
	if err != nil {
		// Without a signing key nothing is forwarded (forward.SignCaller):
		// the caller is answered the refusal, over no connection at all.
		slog.Error("replicaforward: forwarding is off: no client TLS configuration", "protocol", cluster.APIProtocolQUIC, "error", err)
		key = nil
		endpoint = &tlsconfig.QUICEndpoint{}
	}
	return &FrameForwarder{
		cfg:       cfg,
		key:       key,
		nodeID:    nodeID,
		clientTLS: endpoint.Client,
		transport: endpoint.Transport,
		conns:     map[string]*targetConn{},
	}
}

// Close closes every target connection; a forward after Close is never
// sent.
func (f *FrameForwarder) Close() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closed = true
	for ep, cc := range f.conns {
		cc.close("listener stopped")
		delete(f.conns, ep)
	}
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
func exchange(ctx context.Context, stream *quicgo.Stream, endpoint, database string, envelope []byte) (uint16, []byte, error) {
	if dl, ok := ctx.Deadline(); ok {
		_ = stream.SetDeadline(dl)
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
	if err != nil {
		stream.CancelRead(0)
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

// stream opens a request stream to endpoint, dialing when there is no live
// connection. It returns an error when none could be opened: the request then
// never left this node. The connection is shared, so one that failed is
// dropped, but one this caller only stopped waiting on is left to the others.
func (f *FrameForwarder) stream(ctx context.Context, endpoint string) (*quicgo.Stream, error) {
	if cc, ok := f.cached(endpoint); ok {
		s, err := f.open(ctx, endpoint, cc)
		if err == nil || ctx.Err() != nil {
			return s, err
		}
	}
	dialed, err := f.dial(ctx, endpoint)
	if err != nil {
		return nil, err
	}
	cc, ok := f.keep(endpoint, dialed)
	if !ok {
		return nil, errForwardUnreached
	}
	return f.open(ctx, endpoint, cc)
}

// open opens a stream on cc, endpoint's connection. It drops cc when the
// connection is what failed, and leaves it open when ctx ended first: other
// requests may be running on it.
func (f *FrameForwarder) open(ctx context.Context, endpoint string, cc *targetConn) (*quicgo.Stream, error) {
	s, err := cc.conn.OpenStreamSync(ctx)
	if err != nil {
		if ctx.Err() == nil {
			f.drop(endpoint, cc)
		}
		return nil, err
	}
	return s, nil
}

// dial opens a connection to endpoint, within the connection budget
// (Config.ConnectTimeout) so a target that never answers the handshake leaves
// time for the one retry. A handshake that fails, as a restarting or loaded
// target's does, is made again on the reconnect schedule until one passes.
func (f *FrameForwarder) dial(ctx context.Context, endpoint string) (*targetConn, error) {
	connect := f.cfg.ConnectTimeout()
	dctx, cancel := context.WithTimeout(ctx, connect)
	defer cancel()
	var (
		cc      *targetConn
		refused *clusterkeys.WireVersionError
	)
	reached := replicaforward.Reconnect(dctx, connect, func() bool {
		c, err := f.dialOnce(dctx, endpoint)
		if errors.As(err, &refused) {
			// No common wire version: another attempt meets the same
			// alert, so stop retrying.
			return true
		}
		cc = c
		return err == nil
	})
	if refused != nil {
		return nil, refused
	}
	if !reached || cc == nil {
		return nil, errForwardUnreached
	}
	return cc, nil
}

// errForwardUnreached reports that no QUIC connection to the target was
// established within the connect timeout.
var errForwardUnreached = errors.New("replica forwarding: target unreachable")

// dialOnce makes one handshake with endpoint, over a socket of its own
// connected to it.
func (f *FrameForwarder) dialOnce(ctx context.Context, endpoint string) (*targetConn, error) {
	raddr, err := net.ResolveUDPAddr("udp", endpoint)
	if err != nil {
		return nil, err
	}
	udp, err := net.DialUDP("udp", nil, raddr)
	if err != nil {
		return nil, err
	}
	tr := &quicgo.Transport{Conn: connectedPacketConn{udp: udp}}
	conn, err := tr.Dial(ctx, raddr, f.clientTLS, f.transport)
	if err != nil {
		_ = tr.Close()
		_ = udp.Close()
		if refused := alpnRefusal(err, f.clientTLS.NextProtos); refused != nil {
			slog.Warn("replica forwarding: peer refused every QUIC wire version this node offers",
				"endpoint", endpoint, "error", refused.Error())
			return nil, refused
		}
		return nil, err
	}
	return &targetConn{conn: conn, tr: tr, udp: udp}, nil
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

// cached returns the live connection to endpoint.
func (f *FrameForwarder) cached(endpoint string) (*targetConn, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	cc, ok := f.conns[endpoint]
	if !ok || cc.conn.Context().Err() != nil {
		return nil, false
	}
	return cc, true
}

// keep offers cc, just dialed, as endpoint's connection and returns the one to
// use. Concurrent first forwards each dial; the first to finish is kept, and a
// later one is closed unused, since requests may be running on the first. Only
// a dead connection is replaced. A closed forwarder keeps nothing and closes
// cc.
func (f *FrameForwarder) keep(endpoint string, cc *targetConn) (*targetConn, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.closed {
		cc.close("listener stopped")
		return nil, false
	}
	if old, ok := f.conns[endpoint]; ok && old != cc {
		if old.conn.Context().Err() == nil {
			cc.close("not needed")
			return old, true
		}
		old.close("replaced")
	}
	f.conns[endpoint] = cc
	return cc, true
}

// drop closes cc and forgets it, if it is still endpoint's connection.
func (f *FrameForwarder) drop(endpoint string, cc *targetConn) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.conns[endpoint] == cc {
		delete(f.conns, endpoint)
	}
	cc.close("unusable")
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
