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

package clusterkeys_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterkeys"
	"github.com/jeremyhahn/go-qrdb/pkg/keydelivery"
	"github.com/jeremyhahn/go-qrdb/pkg/placement"
	"github.com/jeremyhahn/go-qrdb/pkg/placementpolicy"
)

const credentialCallerHeader = "X-Test-Caller"

var errNoKeyHere = errors.New("no key here")

// credentialNode is one member of a credentialCluster.
type credentialNode struct {
	recv *clusterkeys.Receiver
	cert *testNodeBundle
	url  string

	mu    sync.Mutex
	key   []byte
	asked []string
}

// credentialCluster is nodes that exchange credential data keys over HTTP,
// each request arriving under the caller's own node certificate.
type credentialCluster struct {
	nodes     map[string]*credentialNode
	p         *placement.Placement
	admission *admissionDouble
	urls      mapURLResolver

	mu     sync.Mutex
	bodies [][]byte
}

// callerTransport names the calling node, whose certificate the server then
// presents to the handler, and records every body on the wire.
type callerTransport struct {
	node string
	c    *credentialCluster
}

func (t callerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req = req.Clone(req.Context())
	req.Header.Set(credentialCallerHeader, t.node)
	if req.Body != nil {
		sent, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		t.c.record(sent)
		req.Body = io.NopCloser(bytes.NewReader(sent))
	}
	resp, err := http.DefaultTransport.RoundTrip(req)
	if err != nil {
		return nil, err
	}
	got, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	t.c.record(got)
	resp.Body = io.NopCloser(bytes.NewReader(got))
	return resp, err
}

func (c *credentialCluster) record(b []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bodies = append(c.bodies, b)
}

func (c *credentialCluster) members(context.Context, string) (*placement.Placement, error) {
	return c.p, nil
}

func (c *credentialCluster) sender(t *testing.T, ca *testCABundle, node string) *clusterkeys.Sender {
	t.Helper()
	s, err := clusterkeys.NewSender(c.urls, &http.Client{Transport: callerTransport{node: node, c: c}},
		ca.pool, "cluster.local", nil, c.admission, newTestLogger())
	require.NoError(t, err)
	return s
}

// newCredentialCluster starts a cluster of names, all placed as members.
func newCredentialCluster(t *testing.T, names ...string) (*credentialCluster, *testCABundle) {
	t.Helper()
	ca := newTestCA(t)
	c := &credentialCluster{
		nodes:     map[string]*credentialNode{},
		admission: &admissionDouble{refused: map[string]bool{}},
		urls:      mapURLResolver{},
		p:         &placement.Placement{TenantID: "acme", Database: "home", ShardID: 7},
	}
	for i, name := range names {
		n := &credentialNode{cert: newTestNodeCert(t, ca, "cluster.local", name)}
		c.nodes[name] = n
		c.p.Replicas = append(c.p.Replicas, placement.Replica{ReplicaID: uint64(i + 1), NodeID: name, RaftAddr: name + ":9000"})
	}
	for _, name := range names {
		n := c.nodes[name]
		reg, _ := newTestRegistry(t)
		recv, err := clusterkeys.NewReceiver(newTestKDReceiver(t, n.cert.key, name), reg, &staticPlacementGetter{err: placement.ErrPlacementNotFound},
			"cluster.local", name, ca.pool, nil, c.admission, n.cert.pem, newTestLogger())
		require.NoError(t, err)
		recv.ServeCredentialKeys(c.sender(t, ca, name), c.members, func(_ context.Context, tenantID, node string) ([]byte, error) {
			n.mu.Lock()
			defer n.mu.Unlock()
			n.asked = append(n.asked, tenantID+"/"+node)
			if n.key == nil {
				return nil, errNoKeyHere
			}
			return bytes.Clone(n.key), nil
		})
		n.recv = recv
		mux := http.NewServeMux()
		mux.HandleFunc("/v1/cluster/nodekey", recv.NodeKeyHandler())
		mux.HandleFunc("/v1/cluster/keydelivery", func(w http.ResponseWriter, req *http.Request) {
			caller := c.nodes[req.Header.Get(credentialCallerHeader)]
			(&peerCertInjector{peer: caller.cert.cert, next: recv.Handler()}).ServeHTTP(w, req)
		})
		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)
		n.url = srv.URL
		c.urls[name+":9000"] = srv.URL
	}
	return c, ca
}

func (n *credentialNode) askedBy() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.asked...)
}

func TestAskCredentialKey_FirstMemberThatHasIt(t *testing.T) {
	c, _ := newCredentialCluster(t, "a", "b", "c", "d")
	key := bytes.Repeat([]byte{0x5a}, 32)
	c.nodes["c"].key = key
	c.nodes["d"].key = bytes.Repeat([]byte{0x01}, 32)

	got, err := c.nodes["a"].recv.AskCredentialKey(context.Background(), "acme")
	require.NoError(t, err)
	assert.Equal(t, key, got)
	assert.Equal(t, []string{"acme/a"}, c.nodes["b"].askedBy(), "a member without the key is asked and passed over")
	assert.Equal(t, []string{"acme/a"}, c.nodes["c"].askedBy(), "the key goes to the member that asked")
	assert.Empty(t, c.nodes["d"].askedBy())

	// The key is on the wire only inside an envelope sealed to the asker.
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, b := range c.bodies {
		assert.NotContains(t, string(b), string(key))
		var env keydelivery.Envelope
		if json.Unmarshal(b, &env) != nil {
			continue
		}
		assert.NotContains(t, string(env.Payload), string(key))
		if env.Mode == keydelivery.ModeCredentialKey {
			assert.Equal(t, "a", env.TargetNodeID)
		}
	}
}

func TestAskCredentialKey_NoMemberCanDeliver(t *testing.T) {
	c, _ := newCredentialCluster(t, "a", "b", "c")
	delete(c.urls, "c:9000")
	_, err := c.nodes["a"].recv.AskCredentialKey(context.Background(), "acme")
	require.ErrorIs(t, err, clusterkeys.ErrDelivery)
	require.ErrorIs(t, err, clusterkeys.ErrResolveURL)
	assert.ErrorContains(t, err, `member "b"`)
	assert.ErrorContains(t, err, `member "c"`)

	alone, _ := newCredentialCluster(t, "a")
	_, err = alone.nodes["a"].recv.AskCredentialKey(context.Background(), "acme")
	require.ErrorContains(t, err, "no other member")

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = c.nodes["a"].recv.AskCredentialKey(ctx, "acme")
	require.ErrorIs(t, err, context.Canceled)
}

// The refusals are decided before the key is read: the source is never asked.
func TestAskCredentialKey_RefusedMemberGetsNoKey(t *testing.T) {
	key := bytes.Repeat([]byte{0x5a}, 32)
	t.Run("placement policy", func(t *testing.T) {
		c, _ := newCredentialCluster(t, "a", "b")
		c.nodes["b"].key = key
		c.admission.refused["a"] = true
		_, err := c.nodes["a"].recv.AskCredentialKey(context.Background(), "acme")
		require.ErrorIs(t, err, clusterkeys.ErrDelivery)
		assert.Empty(t, c.nodes["b"].askedBy())
	})
	t.Run("a deliverer the policy refuses is not asked", func(t *testing.T) {
		c, _ := newCredentialCluster(t, "a", "b")
		c.nodes["b"].key = key
		c.admission.refused["b"] = true
		_, err := c.nodes["a"].recv.AskCredentialKey(context.Background(), "acme")
		var refused *placementpolicy.NodeRefusedError
		require.ErrorAs(t, err, &refused)
		assert.Empty(t, c.nodes["b"].askedBy())
	})
	t.Run("not a member", func(t *testing.T) {
		c, ca := newCredentialCluster(t, "a", "b", "gone")
		c.nodes["b"].key = key
		c.p.Replicas = c.p.Replicas[:2]
		_, err := c.nodes["gone"].recv.AskCredentialKey(context.Background(), "acme")
		require.ErrorIs(t, err, clusterkeys.ErrPlacementGate)

		// Asking past its own check, it is refused by the deliverer.
		err = c.sender(t, ca, "gone").Deliver(context.Background(), c.p.Replicas[1], requestMeta(c.p, 1), make([]byte, 32))
		require.ErrorIs(t, err, clusterkeys.ErrDelivery)
		assert.Empty(t, c.nodes["b"].askedBy())
	})
	t.Run("malformed challenge", func(t *testing.T) {
		c, ca := newCredentialCluster(t, "a", "b")
		c.nodes["b"].key = key
		err := c.sender(t, ca, "a").Deliver(context.Background(), c.p.Replicas[1], requestMeta(c.p, 1), []byte("short"))
		require.ErrorIs(t, err, clusterkeys.ErrDelivery)
		assert.Empty(t, c.nodes["b"].askedBy())
	})
	t.Run("another group of the tenant", func(t *testing.T) {
		c, ca := newCredentialCluster(t, "a", "b")
		c.nodes["b"].key = key
		meta := requestMeta(c.p, 1)
		meta.Database = "ledger"
		err := c.sender(t, ca, "a").Deliver(context.Background(), c.p.Replicas[1], meta, make([]byte, 32))
		require.ErrorIs(t, err, clusterkeys.ErrDelivery)
		assert.Empty(t, c.nodes["b"].askedBy())
	})
}

func requestMeta(p *placement.Placement, to int) keydelivery.Meta {
	return keydelivery.Meta{
		TenantID: p.TenantID, Database: p.Database, ShardID: p.ShardID,
		ReplicaID: p.Replicas[to].ReplicaID, TargetNodeID: p.Replicas[to].NodeID,
		Mode: keydelivery.ModeCredentialKeyRequest,
	}
}

// An answer is taken only when it returns the challenge under this node's own
// delivery context: anyone can seal to a public key.
func TestAskCredentialKey_ForgedAnswer(t *testing.T) {
	seal := func(t *testing.T, a *testNodeBundle, edit func(*keydelivery.Meta), plaintext []byte) []byte {
		t.Helper()
		meta := keydelivery.Meta{TenantID: "acme", Database: "home", ShardID: 7, ReplicaID: 1, TargetNodeID: "a", Mode: keydelivery.ModeCredentialKey}
		edit(&meta)
		env, err := keydelivery.Seal(&a.key.PublicKey, meta, plaintext)
		require.NoError(t, err)
		b, err := json.Marshal(env)
		require.NoError(t, err)
		return b
	}
	keep := func(*keydelivery.Meta) {}
	for name, body := range map[string]func(*testing.T, *testNodeBundle) []byte{
		"not an envelope": func(*testing.T, *testNodeBundle) []byte { return []byte(`{"imported":true}`) },
		"not JSON":        func(*testing.T, *testNodeBundle) []byte { return []byte("<html>") },
		"no challenge":    func(t *testing.T, a *testNodeBundle) []byte { return seal(t, a, keep, make([]byte, 64)) },
		"too short":       func(t *testing.T, a *testNodeBundle) []byte { return seal(t, a, keep, make([]byte, 32)) },
		"for another member": func(t *testing.T, a *testNodeBundle) []byte {
			return seal(t, a, func(m *keydelivery.Meta) { m.ReplicaID = 2 }, make([]byte, 64))
		},
		"for another tenant": func(t *testing.T, a *testNodeBundle) []byte {
			return seal(t, a, func(m *keydelivery.Meta) { m.TenantID = "other" }, make([]byte, 64))
		},
		"sealed to another key": func(t *testing.T, _ *testNodeBundle) []byte {
			return seal(t, &testNodeBundle{key: mustP256Key(t)}, keep, make([]byte, 64))
		},
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := newCredentialCluster(t, "a", "b")
			answer := body(t, c.nodes["a"].cert)
			forged := newFollowerServer(t, c.nodes["b"].cert, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write(answer)
			})
			c.urls["b:9000"] = forged.URL
			_, err := c.nodes["a"].recv.AskCredentialKey(context.Background(), "acme")
			require.ErrorContains(t, err, "does not match the request")
		})
	}
}

// A data key nobody asked for is refused, and so is a request to a node that
// exchanges none.
func TestCredentialKey_UnaskedAndUnserved(t *testing.T) {
	c, ca := newCredentialCluster(t, "a", "b")
	unasked := requestMeta(c.p, 1)
	unasked.Mode = keydelivery.ModeCredentialKey
	err := c.sender(t, ca, "a").Deliver(context.Background(), c.p.Replicas[1], unasked, make([]byte, 64))
	require.ErrorIs(t, err, clusterkeys.ErrDelivery)

	reg, _ := newTestRegistry(t)
	b := c.nodes["b"]
	plain, _ := newTestReceiverFull(t, ca, b.cert, "b", reg, &staticPlacementGetter{p: c.p})
	_, err = plain.AskCredentialKey(context.Background(), "acme")
	require.ErrorContains(t, err, "exchanges no credential data keys")

	kd := newTestKDReceiver(t, b.cert.key, "b")
	recv, err := clusterkeys.NewReceiver(kd, reg, &staticPlacementGetter{p: c.p}, "cluster.local", "b", ca.pool, nil, nil, b.cert.pem, newTestLogger())
	require.NoError(t, err)
	srv := newFollowerServer(t, b.cert, (&peerCertInjector{peer: c.nodes["a"].cert.cert, next: recv.Handler()}).ServeHTTP)
	c.urls["b:9000"] = srv.URL
	err = c.sender(t, ca, "a").Deliver(context.Background(), c.p.Replicas[1], requestMeta(c.p, 1), make([]byte, 32))
	require.ErrorIs(t, err, clusterkeys.ErrDelivery)
	// Placed and admitted, a key pushed as an answer is still not imported.
	err = c.sender(t, ca, "a").Deliver(context.Background(), c.p.Replicas[1], unasked, make([]byte, 64))
	require.ErrorIs(t, err, clusterkeys.ErrDelivery)
}

func TestAskCredentialKey_MembersUnreadable(t *testing.T) {
	c, ca := newCredentialCluster(t, "a", "b")
	unreadable := errors.New("no quorum")
	failing := func(context.Context, string) (*placement.Placement, error) { return nil, unreadable }
	c.nodes["b"].recv.ServeCredentialKeys(c.sender(t, ca, "b"), failing, nil)
	_, err := c.nodes["a"].recv.AskCredentialKey(context.Background(), "acme")
	require.ErrorIs(t, err, clusterkeys.ErrDelivery)
	_, err = c.nodes["b"].recv.AskCredentialKey(context.Background(), "acme")
	require.ErrorIs(t, err, unreadable)
}
