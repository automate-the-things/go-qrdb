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

package moderncvfs

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/sqlitevfs"
)

// stallBackend stalls every snapshot read, once armed, until the caller's
// context is done (or the test ends).
type stallBackend struct {
	*sqlitevfs.MVCCBackend
	armed   atomic.Bool
	stalled chan struct{}
	once    sync.Once
	release chan struct{}
}

func (b *stallBackend) GetAt(ctx context.Context, key []byte, rev int64) ([]byte, bool, error) {
	if b.armed.Load() {
		b.once.Do(func() { close(b.stalled) })
		select {
		case <-ctx.Done():
			return nil, false, ctx.Err()
		case <-b.release:
		}
	}
	return b.MVCCBackend.GetAt(ctx, key, rev)
}

// stallUntilCancelled runs run under a context it cancels once the backend
// stalls, and fails the test unless run returns an error promptly.
func stallUntilCancelled(t *testing.T, b *stallBackend, what string, run func(ctx context.Context) error) {
	t.Helper()
	b.stalled = make(chan struct{})
	b.once = sync.Once{}
	b.armed.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() {
		select {
		case <-b.stalled:
			cancel()
		case <-ctx.Done():
		}
	}()
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatalf("%s with a stalled backend and a cancelled context succeeded, want an error", what)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("%s still blocked in the backend after its context was cancelled", what)
	}
	b.armed.Store(false)
}

func TestVFS_CancelledStatementStopsStalledBackend(t *testing.T) {
	const name = "stmtctx-cancel.db"
	b := &stallBackend{MVCCBackend: newBackend(t), release: make(chan struct{})}
	t.Cleanup(func() { close(b.release) })
	setup(t, name, plainOpener(b, name))
	db := openDB(t, name, "")
	mustExec(t, db, "create table t(a integer primary key, b text)")
	mustExec(t, db, "insert into t(b) values('one'), ('two')")
	// Cached pages are read again once another connection commits.
	other := openDB(t, name, "")
	mustExec(t, other, "insert into t(b) values('three')")

	stallUntilCancelled(t, b, "query", func(ctx context.Context) error {
		var n int
		return db.QueryRowContext(ctx, "select count(*) from t").Scan(&n)
	})
	stallUntilCancelled(t, b, "transaction", func(ctx context.Context) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()
		_, err = tx.ExecContext(ctx, "insert into t(b) values('four')")
		return err
	})

	// The connection is still usable once the backend answers again.
	if n := count(t, db, "t"); n != 3 {
		t.Fatalf("rows after the cancelled statements = %d, want 3", n)
	}
}
