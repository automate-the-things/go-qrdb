//go:build integration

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

package integration_test

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	dberrors "github.com/jeremyhahn/go-qrdb/pkg/errors"
	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestUniqueBatch_ConflictOnEveryTransport pins that a batch, and the branch a
// transaction runs, giving a held unique value to a second key is refused as a
// conflict on a three-node cluster, on the pebble state machine as on the mvcc
// one and through every transport. The refused set writes nothing on any node,
// a set that releases the value first is accepted, and the group serves writes
// after each.
func TestUniqueBatch_ConflictOnEveryTransport(t *testing.T) {
	for _, sm := range []string{"pebble", "mvcc"} {
		t.Run(sm, func(t *testing.T) {
			c := startAllTransportsCluster(t, sm)
			// Each state machine checks a set in op order, by which an
			// earlier op releases a value, once its feature is active. The
			// features activate one after another and the pebble one is
			// the last, so the wait covers the whole list.
			waitForFeatureActive(t, c.logs, featuregate.OrderedUniqueCheck, 4*time.Minute)
			waitForFeatureActive(t, c.logs, featuregate.OrderedUniquePebble, 4*time.Minute)
			certPath, keyPath := c.ca.boundAdminCert(t, c.dataDirs[0])

			for i, proto := range multiProtocols {
				t.Run(proto.name, func(t *testing.T) {
					// The transports spread over the nodes, so a set is
					// proposed by the leader and forwarded by a follower.
					n := i % len(c.adminPorts)
					client := sdkClientForProtocolAs(t, &multiProtoNode{
						ca:         c.ca,
						restPort:   c.adminPorts[n],
						grpcPort:   c.grpcPorts[n],
						quicPort:   c.quicPorts[n],
						mcpPort:    c.mcpPorts[n],
						unixSocket: c.unixPaths[n],
					}, proto, certPath, keyPath)
					defer client.Close()
					assertUniqueOpSets(t, c, client, "uniquebatch/"+proto.name+"/", "unique-batch-"+proto.name)
				})
			}
		})
	}
}

// assertUniqueOpSets drives the op sets of
// TestUniqueBatch_ConflictOnEveryTransport through client, on keys under
// prefix and the unique index indexName scoped to them.
func assertUniqueOpSets(t *testing.T, c *allTransportsCluster, client *sdk.Client, prefix, indexName string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}

	const held = `{"email":"held@example.com"}`
	holder, taker := prefix+"holder", prefix+"taker"
	put := func(key, value string) transport.Op {
		return transport.Op{Type: transport.OpPut, Key: []byte(key), Value: []byte(value)}
	}
	batch := func(ops ...transport.Op) error {
		_, err := client.Batch().ExecuteBatch(ctx, ops)
		return err
	}
	// transaction runs ops on its success branch when wanted is the value
	// holder holds, and on its failure branch otherwise; the branch it does
	// not run writes a key no assertion expects.
	transaction := func(wanted string, success bool, ops ...transport.Op) error {
		req := &transport.TransactionRequest{
			Compares: []transport.Compare{{
				Key: []byte(holder), Target: transport.CompareValue, Result: transport.CompareEqual, Value: []byte(wanted),
			}},
			SuccessOps: ops,
			FailureOps: []transport.Op{put(prefix+"other-branch", `{}`)},
		}
		if !success {
			req.SuccessOps, req.FailureOps = req.FailureOps, req.SuccessOps
		}
		_, err := client.Transaction().ExecuteTransaction(ctx, req)
		return err
	}

	if err := client.Index().IndexCreate(ctx, indexName, "email", transport.IndexConfig{Unique: true, KeyPrefix: prefix}); err != nil {
		t.Fatalf("create unique index %s: %v", indexName, err)
	}
	if err := client.KV().Put(ctx, holder, []byte(held)); err != nil {
		t.Fatalf("put %s: %v", holder, err)
	}

	// The op before the violating one is admissible by itself.
	conflicting := []transport.Op{
		put(prefix+"first", `{"email":"first@example.com"}`),
		put(taker, held),
	}
	for _, tc := range []struct {
		name string
		run  func() error
	}{
		{"batch", func() error { return batch(conflicting...) }},
		{"success-branch", func() error { return transaction(held, true, conflicting...) }},
		{"failure-branch", func() error { return transaction("no such value", false, conflicting...) }},
	} {
		err := tc.run()
		var qe *dberrors.QRDBError
		if !errors.As(err, &qe) || qe.Code != dberrors.ErrConflict {
			t.Fatalf("%s giving a held unique value to a second key: err = %v, want a conflict", tc.name, err)
		}

		// The next command applies on every node, and once it has, the
		// refused set before it has been decided there too.
		after := prefix + "after-" + tc.name
		if err := client.KV().Put(ctx, after, []byte("served")); err != nil {
			t.Fatalf("put after the refused %s: %v", tc.name, err)
		}
		for i, port := range c.adminPorts {
			waitForKV(t, c.ca, port, after, []byte("served"), 15*time.Second)
			for _, key := range []string{prefix + "first", taker, prefix + "other-branch"} {
				requireAbsentKey(t, c, i, key)
			}
		}
		requireIndexHolders(t, ctx, client, indexName, "held@example.com", holder)
		requireIndexHolders(t, ctx, client, indexName, "first@example.com")
	}

	// A set that releases the value first gives it to the second key, and
	// the branch of a transaction gives it back.
	if err := batch(transport.Op{Type: transport.OpDelete, Key: []byte(holder)}, put(taker, held)); err != nil {
		t.Fatalf("batch taking a value its first op releases: %v", err)
	}
	requireIndexHolders(t, ctx, client, indexName, "held@example.com", taker)
	if err := transaction("no such value", false, put(taker, `{"email":"moved@example.com"}`), put(holder, held)); err != nil {
		t.Fatalf("transaction taking a value its first op releases: %v", err)
	}
	requireIndexHolders(t, ctx, client, indexName, "held@example.com", holder)
	requireIndexHolders(t, ctx, client, indexName, "moved@example.com", taker)
	for _, port := range c.adminPorts {
		waitForKV(t, c.ca, port, holder, []byte(held), 15*time.Second)
		waitForKV(t, c.ca, port, taker, []byte(`{"email":"moved@example.com"}`), 15*time.Second)
	}

	// Overwriting the holder with a value that is not JSON releases the value
	// for a later command too, by a batch and by a transaction.
	if err := batch(put(holder, "no document")); err != nil {
		t.Fatalf("batch overwriting the holder with no document: %v", err)
	}
	requireIndexHolders(t, ctx, client, indexName, "held@example.com")
	if err := batch(put(taker, held)); err != nil {
		t.Fatalf("later batch taking the value the overwrite released: %v", err)
	}
	requireIndexHolders(t, ctx, client, indexName, "held@example.com", taker)
	if err := transaction("no such value", false, put(taker, "no document")); err != nil {
		t.Fatalf("transaction overwriting the holder with no document: %v", err)
	}
	requireIndexHolders(t, ctx, client, indexName, "held@example.com")
	if err := transaction("no document", true, put(holder, held)); err != nil {
		t.Fatalf("later transaction taking the value the overwrite released: %v", err)
	}
	requireIndexHolders(t, ctx, client, indexName, "held@example.com", holder)
}

// requireAbsentKey fails the test unless node i answers that key is not found.
func requireAbsentKey(t *testing.T, c *allTransportsCluster, i int, key string) {
	t.Helper()
	code, body := kvRequest(t, mtlsHTTPClient(t, c.ca, 10*time.Second), http.MethodGet, c.adminPorts[i], "", key, nil, "")
	if code != http.StatusNotFound {
		t.Fatalf("node %d: get %s after its op set was refused = %d %q, want 404", i+1, key, code, body)
	}
}

// requireIndexHolders fails the test unless the index comes to list exactly
// keys under value on the node client is connected to.
func requireIndexHolders(t *testing.T, ctx context.Context, client *sdk.Client, indexName, value string, keys ...string) {
	t.Helper()
	var got []string
	var err error
	if !pollUntil(15*time.Second, 100*time.Millisecond, func() bool {
		var resp *transport.IndexQueryResponse
		if resp, err = client.Index().IndexQuery(ctx, indexName, value); err != nil {
			return false
		}
		got = resp.Keys
		return len(got) == len(keys) && (len(keys) == 0 || got[0] == keys[0])
	}) {
		t.Fatalf("index query %s for %s = %v, err=%v, want %v", indexName, value, got, err, keys)
	}
}
