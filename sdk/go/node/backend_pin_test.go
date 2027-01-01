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

//go:build !integration

package node

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/role"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/server"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenantid"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/sdk/go/testutil/qrdbdharness"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

const (
	backendPinPassphrase = "backend-pin-test"
	goodBackendPin       = "good-backend-pin-81f2"
	badBackendPin        = "bad-backend-pin-37c9"
)

// errWrongBackendPin is the receiver's own refusal.
var errWrongBackendPin = errors.New("the key backend refused the PIN")

// backendPinReceiver is the embedding program's receiver: it accepts
// goodBackendPin and records, for every call, whether the barrier was sealed.
type backendPinReceiver struct {
	mu     sync.Mutex
	node   *Node
	sealed []bool
}

func (r *backendPinReceiver) attach(n *Node) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.node = n
}

func (r *backendPinReceiver) receive(_ context.Context, pin []byte) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.sealed = append(r.sealed, r.node.barrier.Load().IsSealed())
	if string(pin) != goodBackendPin {
		return errWrongBackendPin
	}
	return nil
}

// requireCalls asserts that the receiver was called n times, each with the
// barrier open.
func (r *backendPinReceiver) requireCalls(t *testing.T, n int) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	require.Len(t, r.sealed, n, "calls of the backend PIN receiver")
	for i, sealed := range r.sealed {
		require.False(t, sealed, "call %d reached the receiver before the barrier was open", i)
	}
}

// backendPinNode boots a node, standalone or a single Raft member, whose
// system barrier is initialised and sealed.
func backendPinNode(t *testing.T, clustered bool, configure func(*testing.T, *qrdbconfig.Config), srvOpts []server.ServerOption, opts ...NodeOption) (*Node, *qrdbconfig.Config, *qrdbdharness.CA) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	certDir := t.TempDir()
	ca, err := qrdbdharness.NewCA(certDir)
	require.NoError(t, err)
	kp, err := ca.Issue(certDir, qrdbdharness.WithSubject("node", ""), qrdbdharness.WithServerAuth())
	require.NoError(t, err)
	cert, err := kp.TLSCertificate()
	require.NoError(t, err)
	srvOpts = append([]server.ServerOption{
		server.WithTLS(&tls.Config{
			Certificates: []tls.Certificate{cert},
			ClientCAs:    ca.Pool,
			ClientAuth:   tls.VerifyClientCertIfGiven,
			MinVersion:   tls.VersionTLS13,
		}),
		server.WithCACertPool(ca.Pool),
	}, srvOpts...)

	var n *Node
	cfg := sealedStandaloneConfig(t, t.TempDir())
	if clustered {
		ports, perr := qrdbdharness.ReserveUDPPorts(1)
		require.NoError(t, perr)
		r := formationReplica{id: 1, addr: "127.0.0.1:" + strconv.Itoa(ports[0])}
		cfg = sealClustered(formationConfig(t, r, ""))
		cfg.Server.Host = "127.0.0.1"
		configure(t, cfg)
		n, err = NewClusteredNode(ctx, cfg, map[uint64]string{1: r.addr}, srvOpts, opts...)
	} else {
		cfg.Server.Host = "127.0.0.1"
		configure(t, cfg)
		n, err = NewStandaloneNode(ctx, cfg, srvOpts, opts...)
	}
	require.NoError(t, err)
	t.Cleanup(func() { _ = n.Close() })
	require.NoError(t, n.Unseal(ctx, seal.MustCredentials(ctx, []byte(backendPinPassphrase))))
	if clustered {
		awaitWritable(ctx, t, n)
	}
	require.NoError(t, n.Client().Barrier().BarrierSeal(ctx))
	require.True(t, n.IsSealed())
	return n, cfg, ca
}

// backendPinClient is the slice of an SDK transport these tests drive.
type backendPinClient interface {
	BarrierUnseal(ctx context.Context, req *transport.BarrierUnsealRequest) error
}

// unsealWithPin sends one unseal request carrying pin and asserts that the
// transport zeroed the request's PIN buffer.
func unsealWithPin(t *testing.T, c backendPinClient, secret, pin string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	buf := transport.Secret(pin)
	err := c.BarrierUnseal(ctx, &transport.BarrierUnsealRequest{Secret: []byte(secret), BackendPin: buf})
	require.Equal(t, make([]byte, len(pin)), []byte(buf), "the request's PIN outlived the call")
	return err
}

// requireBackendPinRefused asserts the typed refusal, and that its text holds
// neither PIN.
func requireBackendPinRefused(t *testing.T, err error) {
	t.Helper()
	var refused *seal.BackendPinRefusedError
	require.ErrorAs(t, err, &refused)
	require.NotContains(t, err.Error(), badBackendPin)
}

// driveBackendPin is the row's exchange over one client of a sealed node.
func driveBackendPin(t *testing.T, n *Node, recv *backendPinReceiver, c backendPinClient) {
	t.Helper()
	require.Error(t, unsealWithPin(t, c, "not the passphrase", goodBackendPin))
	require.True(t, n.IsSealed(), "a wrong unseal secret opened the barrier")
	recv.requireCalls(t, 0)

	requireBackendPinRefused(t, unsealWithPin(t, c, backendPinPassphrase, badBackendPin))
	require.False(t, n.IsSealed(), "a refused backend PIN must leave the barrier open")
	recv.requireCalls(t, 1)

	require.NoError(t, unsealWithPin(t, c, backendPinPassphrase, goodBackendPin), "the right PIN on the open barrier")
	require.False(t, n.IsSealed())
	recv.requireCalls(t, 2)
}

// backendPinModes runs fn on a standalone node and on a Raft member.
func backendPinModes(t *testing.T, fn func(t *testing.T, clustered bool)) {
	for name, clustered := range map[string]bool{"standalone": false, "raft": true} {
		t.Run(name, func(t *testing.T) { fn(t, clustered) })
	}
}

// dialBackendPin connects tt's SDK transport to n as cred.
func dialBackendPin(t *testing.T, tt sealDisabledTransport, n *Node, ca *qrdbdharness.CA, cred callerCredential) backendPinClient {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	tr, err := tt.dial(n, transport.WithTLSConfig(cred.clientTLS(ca)))
	require.NoError(t, err)
	t.Cleanup(func() { _ = tr.Close() })
	require.NoError(t, tr.Connect(ctx))
	c, ok := tr.(backendPinClient)
	require.True(t, ok, "%s has no BarrierUnseal", tt.name)
	return c
}

// The receiver gets the PIN once the barrier is open and never when the unseal
// fails, on every transport; a refused PIN leaves the barrier open and is
// given again without a seal.
func TestBackendPin_EveryTransport(t *testing.T) {
	backendPinModes(t, func(t *testing.T, clustered bool) {
		for _, tt := range sealDisabledTransports() {
			t.Run(tt.name, func(t *testing.T) {
				recv := &backendPinReceiver{}
				n, _, ca := backendPinNode(t, clustered, tt.configure, nil, WithBackendPinReceiver(recv.receive))
				recv.attach(n)
				driveBackendPin(t, n, recv, dialBackendPin(t, tt, n, ca, callerCredential{}))
			})
		}
		t.Run("embedded", func(t *testing.T) {
			recv := &backendPinReceiver{}
			n, _, _ := backendPinNode(t, clustered, func(*testing.T, *qrdbconfig.Config) {}, nil, WithBackendPinReceiver(recv.receive))
			recv.attach(n)
			driveBackendPin(t, n, recv, n.Client().Barrier())
		})
	})
}

// The embedded caller is in the program's own process, so its refusal wraps
// the receiver's error.
func TestBackendPin_EmbeddedRefusalWrapsTheReceiversError(t *testing.T) {
	recv := &backendPinReceiver{}
	n, _, _ := backendPinNode(t, false, func(*testing.T, *qrdbconfig.Config) {}, nil, WithBackendPinReceiver(recv.receive))
	recv.attach(n)
	err := unsealWithPin(t, n.Client().Barrier(), backendPinPassphrase, badBackendPin)
	requireBackendPinRefused(t, err)
	require.ErrorIs(t, err, errWrongBackendPin)
}

// A node whose program registered no receiver refuses the PIN before the
// barrier is touched, on every transport: the right secret leaves it sealed.
func TestBackendPin_NoReceiverStaysSealed(t *testing.T) {
	backendPinModes(t, func(t *testing.T, clustered bool) {
		for _, tt := range sealDisabledTransports() {
			t.Run(tt.name, func(t *testing.T) {
				n, _, ca := backendPinNode(t, clustered, tt.configure, nil)
				c := dialBackendPin(t, tt, n, ca, callerCredential{})
				var unsupported *seal.BackendPinUnsupportedError
				require.ErrorAs(t, unsealWithPin(t, c, backendPinPassphrase, goodBackendPin), &unsupported)
				require.True(t, n.IsSealed(), "a refused request opened the barrier")
			})
		}
		t.Run("embedded", func(t *testing.T) {
			n, _, _ := backendPinNode(t, clustered, func(*testing.T, *qrdbconfig.Config) {}, nil)
			var unsupported *seal.BackendPinUnsupportedError
			require.ErrorAs(t, unsealWithPin(t, n.Client().Barrier(), backendPinPassphrase, goodBackendPin), &unsupported)
			require.True(t, n.IsSealed())
		})
	})
}

// enrolBackendPinCaller enrols a certificate caller named subject that holds
// perms.
func enrolBackendPinCaller(t *testing.T, n *Node, ca *qrdbdharness.CA, subject string, perms ...permission.Permission) callerCredential {
	t.Helper()
	kp, err := ca.Issue(t.TempDir(), qrdbdharness.WithSubject(subject, tenantid.System))
	require.NoError(t, err)
	cert, err := kp.TLSCertificate()
	require.NoError(t, err)
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	require.NoError(t, err)
	ctx := context.Background()
	r, err := n.Services().Role.CreateRole(ctx, &role.CreateRoleRequest{
		Name: subject, TenantID: tenantid.System, Permissions: perms,
	})
	require.NoError(t, err)
	u, err := n.Services().User.CreateUser(ctx, &user.CreateUserRequest{
		WithoutEmailLoginKey: true, Username: subject, TenantID: tenantid.System, RoleIDs: []string{r.ID},
	})
	require.NoError(t, err)
	_, err = n.Services().User.AddCertBinding(ctx, u.ID, user.ComputeSPKIThumbprint(leaf), 0)
	require.NoError(t, err)
	return callerCredential{cert: &cert}
}

// Over every network transport a caller without seal:unseal is refused on an
// open barrier and the receiver is not called. A sealed node cannot read its
// accounts, so what authorizes an unseal there is the unseal secret: a caller
// without it is refused, and the receiver is not called either.
func TestBackendPin_CallerWithoutUnsealPermission(t *testing.T) {
	for _, tt := range sealDisabledTransports() {
		t.Run(tt.name, func(t *testing.T) {
			recv := &backendPinReceiver{}
			n, ca := newBearerNode(t, func(t *testing.T, cfg *qrdbconfig.Config) {
				sealClustered(cfg)
				tt.configure(t, cfg)
			}, WithSealPassphrase([]byte(backendPinPassphrase)), WithBackendPinReceiver(recv.receive))
			recv.attach(n)
			allowed := dialBackendPin(t, tt, n, ca, enrolBackendPinCaller(t, n, ca, "pin-allowed", permission.AdminStatus, permission.SealUnseal))
			denied := dialBackendPin(t, tt, n, ca, enrolBackendPinCaller(t, n, ca, "pin-denied", permission.AdminStatus, permission.SealStatus))

			require.Error(t, unsealWithPin(t, denied, backendPinPassphrase, goodBackendPin), "a caller without seal:unseal, open barrier")
			recv.requireCalls(t, 0)
			require.NoError(t, unsealWithPin(t, allowed, backendPinPassphrase, goodBackendPin), "a caller holding seal:unseal, open barrier")
			recv.requireCalls(t, 1)

			require.NoError(t, n.barrier.Load().Seal())
			require.Error(t, unsealWithPin(t, denied, "not the passphrase", goodBackendPin), "a caller without the unseal secret, sealed barrier")
			recv.requireCalls(t, 1)
			require.True(t, n.IsSealed())
		})
	}
}

// inProcessCaller drives the in-process client as identity id.
type inProcessCaller struct {
	client transport.BarrierClient
	id     *auth.Identity
}

func (c inProcessCaller) BarrierUnseal(ctx context.Context, req *transport.BarrierUnsealRequest) error {
	return c.client.BarrierUnseal(tenant.WithTenantID(auth.WithIdentity(ctx, c.id), c.id.TenantID), req)
}

// The embedded client checks seal:unseal for a request that carries a PIN on a
// sealed barrier too: a caller without it is refused before the barrier is
// touched, also when it holds the right unseal secret.
func TestBackendPin_EmbeddedCallerWithoutUnsealPermission(t *testing.T) {
	recv := &backendPinReceiver{}
	n, _ := newBearerNode(t, func(_ *testing.T, cfg *qrdbconfig.Config) { sealClustered(cfg) },
		WithSealPassphrase([]byte(backendPinPassphrase)), WithBackendPinReceiver(recv.receive))
	recv.attach(n)
	caller := func(subject string, perm permission.Permission) inProcessCaller {
		r, err := n.Services().Role.CreateRole(context.Background(), &role.CreateRoleRequest{
			Name: subject, TenantID: tenantid.System, Permissions: []permission.Permission{perm},
		})
		require.NoError(t, err)
		return inProcessCaller{client: n.Client().Barrier(), id: &auth.Identity{Subject: subject, TenantID: tenantid.System, Roles: []string{r.ID}}}
	}
	allowed, denied := caller("pin-allowed", permission.SealUnseal), caller("pin-denied", permission.SealStatus)
	otherTenant := inProcessCaller{client: allowed.client, id: &auth.Identity{Subject: "pin-other", TenantID: "acme", Roles: allowed.id.Roles}}

	require.Error(t, unsealWithPin(t, denied, backendPinPassphrase, goodBackendPin))
	require.Error(t, unsealWithPin(t, otherTenant, backendPinPassphrase, goodBackendPin))
	require.Error(t, unsealWithPin(t, n.Client().Barrier(), backendPinPassphrase, goodBackendPin), "a caller with no identity")
	recv.requireCalls(t, 0)
	require.NoError(t, unsealWithPin(t, allowed, backendPinPassphrase, goodBackendPin))
	recv.requireCalls(t, 1)

	require.NoError(t, n.barrier.Load().Seal())
	require.Error(t, unsealWithPin(t, denied, backendPinPassphrase, goodBackendPin))
	require.True(t, n.IsSealed(), "a caller without seal:unseal opened the barrier")
	recv.requireCalls(t, 1)
	require.NoError(t, unsealWithPin(t, allowed, backendPinPassphrase, goodBackendPin))
	require.False(t, n.IsSealed())
	recv.requireCalls(t, 2)
}

// lockedBuffer is a log sink several goroutines write.
type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return bytes.Clone(b.buf.Bytes())
}

// pinForms is pin as a log line, a record or a stored value could hold it.
func pinForms(pin string) [][]byte {
	raw := []byte(pin)
	return [][]byte{raw, []byte(hex.EncodeToString(raw)), []byte(base64.StdEncoding.EncodeToString(raw)), []byte(base64.RawURLEncoding.EncodeToString(raw))}
}

// requireNoPin fails when data holds either backend PIN in any form.
func requireNoPin(t *testing.T, where string, data []byte) {
	t.Helper()
	for _, pin := range []string{goodBackendPin, badBackendPin} {
		for _, form := range pinForms(pin) {
			require.False(t, bytes.Contains(data, form), "%s holds the backend PIN", where)
		}
	}
}

// The PIN is in no log line at debug level, in no audit record and in no
// stored key or value, whether it was accepted, refused or never delivered.
// The audit trail says that one was carried and what became of it.
func TestBackendPin_LeavesNoTrace(t *testing.T) {
	backendPinModes(t, func(t *testing.T, clustered bool) {
		logs := &lockedBuffer{}
		trail := audit.NewRingBuffer(4096)
		recv := &backendPinReceiver{}
		tt := sealDisabledTransports()[0]
		n, cfg, ca := backendPinNode(t, clustered, tt.configure,
			[]server.ServerOption{server.WithAuditLogger(trail)},
			WithBackendPinReceiver(recv.receive),
			WithLogger(slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
		recv.attach(n)
		driveBackendPin(t, n, recv, dialBackendPin(t, tt, n, ca, callerCredential{}))

		ctx := context.Background()
		require.NoError(t, putUntilCommitted(ctx, n.Client().KV(), "pin-search/control", []byte("stored after the unseal")))
		entries, err := n.Client().KV().Scan(ctx, "")
		require.NoError(t, err)
		require.Contains(t, entries, "pin-search/control", "the search must read what is stored")
		for k, v := range entries {
			requireNoPin(t, "a stored key", []byte(k))
			requireNoPin(t, "a stored value", v)
		}

		var outcomes []any
		for _, ev := range trail.Snapshot() {
			raw, err := json.Marshal(ev)
			require.NoError(t, err)
			requireNoPin(t, "an audit record", raw)
			if v, ok := ev.Attributes["backend_pin"]; ok {
				require.Equal(t, "barrier", ev.Resource)
				require.Equal(t, "unseal", ev.Action)
				outcomes = append(outcomes, v)
			}
		}
		require.Equal(t, []any{"not_delivered", "refused", "accepted"}, outcomes)

		require.NoError(t, n.Close())
		require.NotEmpty(t, logs.Bytes(), "the search needs log lines to search")
		requireNoPin(t, "a log line", logs.Bytes())
		files := 0
		require.NoError(t, filepath.WalkDir(cfg.Raft.DataDir, func(path string, d fs.DirEntry, err error) error {
			if err != nil || !d.Type().IsRegular() {
				return err
			}
			data, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			files++
			requireNoPin(t, "a stored file", data)
			return nil
		}))
		require.Positive(t, files, "the search needs stored files to search")
	})
}
