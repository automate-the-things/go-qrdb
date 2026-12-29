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

//go:build integration

package integration_test

// An embedded node (sdk/go/node) in a cluster of qrdbd nodes is a full member
// of raft tenant isolation: placed as a replica, it receives the tenant's key
// through the cluster key plane and serves the tenant's database; holding no
// replica, it forwards its embedded client's call to one, as the caller its
// embedder configured.

import (
	"context"
	"crypto/tls"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	mcpwire "github.com/jeremyhahn/go-qrdb/pkg/api/mcp/wire"
	quicwire "github.com/jeremyhahn/go-qrdb/pkg/api/quic/wire"
	"github.com/jeremyhahn/go-qrdb/pkg/replicaforward"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	qrdbnode "github.com/jeremyhahn/go-qrdb/sdk/go/node"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// mixedEmbedded is the embedded node of the mixed cluster: the last of three.
const mixedEmbedded = 2

// TestMixedCluster_EmbeddedNodeServesAndForwardsARaftTenant: two qrdbd nodes
// and one embedded node. The tenant is created through a qrdbd node and its
// anchor database is placed on all three, so the embedded node can only hold
// the tenant's key if a qrdbd node delivered it.
func TestMixedCluster_EmbeddedNodeServesAndForwardsARaftTenant(t *testing.T) {
	var callerCert string
	c := startFwdClusterWith(t, 3, map[int]fwdEmbedded{
		mixedEmbedded: func(ca *testCA) []qrdbnode.NodeOption {
			certPath, keyPath := ca.generateClientCertForTenant(t, fwdTenantID)
			caller, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err != nil {
				t.Fatal(err)
			}
			callerCert = certPath
			return []qrdbnode.NodeOption{qrdbnode.WithEmbeddedCaller(caller)}
		},
	}, false)
	// auth.mtls_binding_policy defaults to "required": the configured
	// caller authenticates, and so forwards, only once enrolled as the
	// writer's binding. The writer lives in the tenant, which the system
	// tenant's admin may not act on, so the tenant's own admin binds it.
	bindUserCert(t, c.admin, c.nodes[c.creator].admin, c.writerID, callerCert)
	emb := c.nodes[mixedEmbedded].embedded
	ctx := c.writerContext()
	rest := restFwdTransport{}

	t.Run("the embedded replica holds the tenant's key and serves its database", func(t *testing.T) {
		// startFwdCluster waited until every node, the embedded one
		// included, authenticated the tenant's caller over REST -- which
		// needs the tenant's key. Its embedded client reads what a qrdbd
		// node wrote, from its own replica.
		// The anchor's group may still be electing its leader: the write is
		// retried until the group commits it.
		qrdbd := 0
		if err := retry(func() error {
			if a := rest.put(t, c, qrdbd, fwdAsWriter, "fwd-anchor", "mixed/k1", "from-qrdbd"); !a.ok {
				return &fwdAnswerError{a: a}
			}
			return nil
		}); err != nil {
			t.Fatalf("Put through qrdbd node %d: %v", qrdbd+1, err)
		}
		scoped, err := emb.Client().DatabaseScoped("fwd-anchor")
		if err != nil {
			t.Fatal(err)
		}
		var got []byte
		if err := retry(func() (err error) { got, err = scoped.KV().Get(ctx, "mixed/k1"); return err }); err != nil || string(got) != "from-qrdbd" {
			t.Fatalf("the embedded replica read %q, %v; want the qrdbd node's write", got, err)
		}
	})

	t.Run("the embedded node forwards to a qrdbd replica as its configured caller", func(t *testing.T) {
		db, replica := c.singleReplicaDatabaseAvoiding(t, mixedEmbedded)
		scoped, err := emb.Client().DatabaseScoped(db)
		if err != nil {
			t.Fatal(err)
		}
		if err := retry(func() error { return scoped.KV().Put(ctx, "mixed/k2", []byte("from-embedded")) }); err != nil {
			t.Fatalf("the embedded node's forwarded Put to %s: %v", db, err)
		}
		if a := rest.get(t, c, replica, fwdAsWriter, db, "mixed/k2"); !a.ok || a.servedBy != "" || a.value != "from-embedded" {
			t.Fatalf("qrdbd replica %d answered %s; want the embedded node's write, served locally", replica+1, a.detail)
		}
	})
}

// lostAnswerCodes is what each transport answers when the leader's answer to a
// forwarded call was lost: unavailable, or deadline exceeded when nothing came
// back in time. REST, a gateway here, answers 502.
var lostAnswerCodes = map[string][]int{
	"rest":     {http.StatusBadGateway},
	"grpc":     {int(codes.Unavailable), int(codes.DeadlineExceeded)},
	"unix":     {int(codes.Unavailable), int(codes.DeadlineExceeded)},
	"quic":     {int(quicwire.StatusUnavailable), int(quicwire.StatusDeadlineExceeded)},
	"embedded": {int(quicwire.StatusUnavailable), int(quicwire.StatusDeadlineExceeded)},
	"mcp":      {int(mcpwire.CodeUnavailable), int(mcpwire.CodeDeadlineExceeded)},
}

// assertLostAnswer fails unless err is proto's answer for a forwarded call
// whose answer was lost. A NOT_LEADER refusal, or a leader to go to, would
// tell the caller nothing was applied and to send the call again.
func assertLostAnswer(t *testing.T, proto string, err error) {
	t.Helper()
	var refused *transport.NotLeaderError
	if errors.As(err, &refused) {
		t.Fatalf("[%s] the lost answer was reported as a not-leader refusal: %v", proto, err)
	}
	var reqErr *transport.RequestError
	if !errors.As(err, &reqErr) {
		t.Fatalf("[%s] err = %v (%T), want *transport.RequestError", proto, err, err)
	}
	if !slices.Contains(lostAnswerCodes[proto], reqErr.StatusCode) {
		t.Fatalf("[%s] status = %d (%v), want one of %v", proto, reqErr.StatusCode, err, lostAnswerCodes[proto])
	}
	if reqErr.Reason == replicaforward.ReasonNotLeader || replicaforward.LeaderRaftAddr(reqErr.Metadata) != "" {
		t.Fatalf("[%s] reason %q, metadata %v; want no not-leader reason and no leader", proto, reqErr.Reason, reqErr.Metadata)
	}
}

// TestMixedCluster_LostLeaderAnswerIsNotNotLeader: a follower forwards a call
// to the leader, which applies it, and the answer is lost on the way back. The
// caller must learn that the call may have been applied, on every transport.
// leaderUnknown reports whether err is a replica's refusal that it does not
// lead the shard and that names no leader: the replica has just started, or
// its group is electing. Nothing was applied, so the call can be sent again.
func leaderUnknown(err error) bool {
	var reqErr *transport.RequestError
	return errors.As(err, &reqErr) && reqErr.Reason == replicaforward.ReasonNotLeader &&
		replicaforward.LeaderRaftAddr(reqErr.Metadata) == ""
}

// moveLeadership hands the shard's leadership to replicaID through client. It
// repeats the call only while the answer is leaderUnknown, until ctx or
// retry's budget ends; any other answer is returned at once.
func moveLeadership(ctx context.Context, client *sdk.Client, shardID, replicaID uint64) error {
	var err error
	if unknown := retry(func() error {
		if err = client.Cluster().TransferLeadership(ctx, shardID, replicaID); leaderUnknown(err) {
			return err
		}
		return nil
	}); unknown != nil {
		return unknown
	}
	return err
}

func TestMixedCluster_LostLeaderAnswerIsNotNotLeader(t *testing.T) {
	var callerCert string
	c := startFwdClusterWith(t, 3, map[int]fwdEmbedded{
		mixedEmbedded: func(ca *testCA) []qrdbnode.NodeOption {
			certPath, keyPath := ca.generateClientCertForTenant(t, fwdTenantID)
			caller, err := tls.LoadX509KeyPair(certPath, keyPath)
			if err != nil {
				t.Fatal(err)
			}
			callerCert = certPath
			return []qrdbnode.NodeOption{qrdbnode.WithEmbeddedCaller(caller)}
		},
	}, true)
	bindUserCert(t, c.admin, c.nodes[c.creator].admin, c.writerID, callerCert)

	status := mtlsHTTPClient(t, c.ca, 5*time.Second)
	var nodes [3]*multiProtoNode
	var replicaIDs [3]uint64
	for i, n := range c.nodes {
		nodes[i] = &multiProtoNode{ca: c.ca, clientCert: c.sysCert, clientKey: c.sysKey,
			restPort: n.admin, grpcPort: n.grpc, quicPort: n.quic, mcpPort: n.mcp, unixSocket: n.unix}
		replicaIDs[i] = uint64(i + 1)
	}

	for _, proto := range multiProtocols {
		t.Run(proto.name, func(t *testing.T) {
			// Only the two qrdbd nodes serve every transport, so one of them
			// leads and the other forwards.
			leader := agreedShard1Leader(t, status, nodes, replicaIDs, []int{0, 1, 2}, 60*time.Second)
			if leader == mixedEmbedded {
				if err := transferShard1Leadership(t, nodes[0], multiProtocols[0], "sdk", replicaIDs[0]); err != nil {
					t.Fatalf("move shard 1 to a qrdbd node: %v", err)
				}
				leader = agreedShard1Leader(t, status, nodes, replicaIDs, []int{0, 1, 2}, 60*time.Second)
			}
			via := 1 - leader

			// The write is the hand-over of shard 1 to the follower the call
			// goes through, which is applied once that follower leads.
			applied := func() bool {
				_, _, leads := shard1View(t, status, nodes[via].restPort)
				return leads
			}
			c.nodes[leader].loseAnswers(applied)
			defer c.nodes[leader].keepAnswers()
			err := transferShard1Leadership(t, nodes[via], proto, "sdk", replicaIDs[via])
			if !applied() {
				t.Fatalf("[%s] node %d does not lead shard 1: the leader did not apply the call (%v)", proto.name, via+1, err)
			}
			assertLostAnswer(t, proto.name, err)
		})
	}

	// The embedded client forwards a lease's remaining TTL, which only the
	// leader of the database's group knows.
	t.Run("embedded", func(t *testing.T) {
		shardID := c.createDatabase(t, "lost-answer", 3)
		p := c.placementOf(t, shardID, 3)
		if p.leader == mixedEmbedded {
			client := sdkClientForProtocolAs(t, nodes[0], multiProtocols[0], c.sysCert, c.sysKey)
			defer func() { _ = client.Close() }()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := client.Connect(ctx); err != nil {
				t.Fatal(err)
			}
			if err := moveLeadership(ctx, client, shardID, p.replicas[0]); err != nil {
				t.Fatalf("move shard %d to a qrdbd node: %v", shardID, err)
			}
			p = c.placementOf(t, shardID, 3)
		}
		scoped, err := c.nodes[mixedEmbedded].embedded.Client().DatabaseScoped("lost-answer")
		if err != nil {
			t.Fatal(err)
		}
		ctx := c.writerContext()
		var lease *transport.LeaseInfo
		if err := retry(func() (err error) { lease, err = scoped.Lease().LeaseGrant(ctx, 600); return err }); err != nil {
			t.Fatalf("LeaseGrant: %v", err)
		}
		// The first forward opens the connection to the leader, so the next
		// call is sent and only its answer can be lost.
		ttl := func() error { _, err := scoped.Lease().LeaseTimeToLive(ctx, lease.ID); return err }
		if err := retry(ttl); err != nil {
			t.Fatalf("LeaseTimeToLive forwarded to the leader: %v", err)
		}
		leader := c.nodes[p.leader]
		leader.loseAnswers(func() bool { return true })
		defer leader.keepAnswers()
		assertLostAnswer(t, "embedded", ttl())

		leader.keepAnswers()
		if err := retry(ttl); err != nil {
			t.Fatalf("LeaseTimeToLive once answers arrive again: %v", err)
		}
	})
}

// fwdAnswerError is a transport answer that was not a success.
type fwdAnswerError struct{ a fwdAnswer }

func (e *fwdAnswerError) Error() string { return "answered " + e.a.detail }

// singleReplicaDatabaseAvoiding creates single-replica databases until one is
// placed on a node other than avoid, and returns it and that node.
func (c *fwdCluster) singleReplicaDatabaseAvoiding(t *testing.T, avoid int) (string, int) {
	t.Helper()
	for k := range 12 {
		name := "mixed-db-" + strconv.Itoa(k)
		p := c.placementOf(t, c.createDatabase(t, name, 1), 1)
		for i := range p.replicas {
			if i != avoid {
				return name, i
			}
		}
	}
	t.Fatalf("twelve single-replica databases were all placed on node %d", avoid+1)
	return "", 0
}
