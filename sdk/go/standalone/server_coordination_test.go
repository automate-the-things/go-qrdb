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

package standalone

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// newCoordinationServer boots the flat embedded server over memory storage.
func newCoordinationServer(t *testing.T) *Server {
	t.Helper()
	srv, err := NewServer(context.Background(), &ServerConfig{Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })
	return srv
}

// The flat embedded server used to build its engine with no watch hub, so a
// watch opened through it registered on a hub nothing published to and never
// delivered -- and it composed no watch or lock service at all. It now
// composes the engine, watch hub and lessor the standalone node does.
func TestServer_WatchDeliversChanges(t *testing.T) {
	srv := newCoordinationServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	ch, err := srv.Client().Watch().WatchPrefix(ctx, "flat/", transport.WatchOptions{})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	if err := srv.Client().KV().Put(ctx, "flat/a", []byte("1")); err != nil {
		t.Fatalf("put: %v", err)
	}
	select {
	case resp, ok := <-ch:
		if !ok || len(resp.Events) == 0 || string(resp.Events[0].Kv.Key) != "flat/a" {
			t.Fatalf("watch delivered %+v (open=%v), want the PUT of flat/a", resp, ok)
		}
	case <-ctx.Done():
		t.Fatal("the watch never delivered the put")
	}
}

// A lease nobody keeps alive expires and takes its key with it: the server
// runs the expiry sweeper over the engine's lessor.
func TestServer_LeaseExpiryDeletesKeys(t *testing.T) {
	srv := newCoordinationServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := srv.Client()

	l, err := c.Lease().LeaseGrant(ctx, 1)
	if err != nil {
		t.Fatalf("grant: %v", err)
	}
	if _, err := c.MVCC().PutWithLease(ctx, "flat/leased", []byte("v"), l.ID); err != nil {
		t.Fatalf("put with lease: %v", err)
	}
	for {
		if _, err := c.KV().Get(ctx, "flat/leased"); err != nil {
			var notFound *transport.KeyNotFoundError
			if !errors.As(err, &notFound) {
				t.Fatalf("get after expiry: %v, want KeyNotFoundError", err)
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatal("the leased key outlived its 1s lease: nothing swept it")
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func TestServer_LockServed(t *testing.T) {
	srv := newCoordinationServer(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	lk := srv.Client().Lock()

	held, err := lk.LockTryLock(ctx, &transport.LockAcquireRequest{Key: "flat/lock", HolderID: "a", TTL: 30})
	if err != nil {
		t.Fatalf("try-lock: %v", err)
	}
	if _, err := lk.LockTryLock(ctx, &transport.LockAcquireRequest{Key: "flat/lock", HolderID: "b", TTL: 30}); err == nil {
		t.Fatal("a second holder acquired a held lock")
	}
	if err := lk.LockRelease(ctx, &transport.LockReleaseRequest{Key: "flat/lock", FencingToken: held.FencingToken}); err != nil {
		t.Fatalf("release: %v", err)
	}
}
