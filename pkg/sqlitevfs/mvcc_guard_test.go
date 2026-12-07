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

package sqlitevfs

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/lock"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/writemode"
)

// fakeMVCC is the wrapped MVCC service of a GuardedMVCC: a dry run answers
// plan, an apply restores exactly the keys it is handed, and each single-key
// write is recorded. Any other method panics through the nil embedded
// interface, so a guard that reaches one fails the test.
type fakeMVCC struct {
	service.MVCCKVServicer
	plan     *service.RestoreRevisionResult
	planErr  error
	applyErr error
	reqs     []*service.RestoreRevisionRequest
	writes   []string
}

func (f *fakeMVCC) RestoreToRevision(_ context.Context, req *service.RestoreRevisionRequest) (*service.RestoreRevisionResult, error) {
	f.reqs = append(f.reqs, req)
	if req == nil {
		return nil, nil
	}
	if req.DryRun {
		return f.plan, f.planErr
	}
	if f.applyErr != nil {
		return nil, f.applyErr
	}
	return &service.RestoreRevisionResult{Applied: len(req.Keys)}, nil
}

// applied returns the non-dry-run requests the guard delegated.
func (f *fakeMVCC) applied() []*service.RestoreRevisionRequest {
	var out []*service.RestoreRevisionRequest
	for _, r := range f.reqs {
		if r != nil && !r.DryRun {
			out = append(out, r)
		}
	}
	return out
}

func (f *fakeMVCC) Put(_ context.Context, key string, _ []byte) error {
	f.writes = append(f.writes, key)
	return nil
}

func (f *fakeMVCC) PutWithMode(_ context.Context, key string, _ []byte, _ writemode.Mode) error {
	f.writes = append(f.writes, key)
	return nil
}

func (f *fakeMVCC) PutIfAbsent(_ context.Context, key string, _ []byte) (bool, error) {
	f.writes = append(f.writes, key)
	return true, nil
}

func (f *fakeMVCC) CompareAndSwap(_ context.Context, key string, _, _ []byte) (bool, error) {
	f.writes = append(f.writes, key)
	return true, nil
}

func (f *fakeMVCC) Delete(_ context.Context, key string) error {
	f.writes = append(f.writes, key)
	return nil
}

func (f *fakeMVCC) DeleteWithMode(_ context.Context, key string, _ writemode.Mode) error {
	f.writes = append(f.writes, key)
	return nil
}

func (f *fakeMVCC) CompareAndDelete(_ context.Context, key string, _ []byte) (bool, error) {
	f.writes = append(f.writes, key)
	return true, nil
}

func (f *fakeMVCC) PutWithLease(_ context.Context, key string, _ []byte, _ int64) (*service.KeyValue, error) {
	f.writes = append(f.writes, key)
	return &service.KeyValue{}, nil
}

func (f *fakeMVCC) PutWithLeaseAndMode(_ context.Context, key string, _ []byte, _ int64, _ writemode.Mode) (*service.KeyValue, error) {
	f.writes = append(f.writes, key)
	return &service.KeyValue{}, nil
}

func (f *fakeMVCC) PutEntity(_ context.Context, req *service.PutEntityRequest) (*service.PutEntityResponse, error) {
	f.writes = append(f.writes, "entity")
	return &service.PutEntityResponse{}, nil
}

func (f *fakeMVCC) DeleteEntity(_ context.Context, req *service.DeleteEntityRequest) (*service.DeleteEntityResponse, error) {
	f.writes = append(f.writes, "entity")
	return &service.DeleteEntityResponse{}, nil
}

// fullMVCC is a fakeMVCC that also moves prefixes, reports its revision
// history and holds a compaction policy.
type fullMVCC struct {
	*fakeMVCC
	policy *compaction.Policy
}

func (f *fullMVCC) MovePrefix(context.Context, *service.MovePrefixRequest) (int64, error) {
	return 7, nil
}

func (f *fullMVCC) KeepsRevisionHistory() bool { return false }

func (f *fullMVCC) CompactionPolicy(context.Context) (*compaction.Policy, error) {
	return f.policy, nil
}

func (f *fullMVCC) SetCompactionPolicy(_ context.Context, p *compaction.Policy) error {
	f.policy = p
	return nil
}

// refusingLocker is a writer-lock service whose every lock attempt fails
// with err.
type refusingLocker struct{ err error }

func (r refusingLocker) TryLock(context.Context, string, string, time.Duration, bool) (*lock.Lock, error) {
	return nil, r.err
}

func (r refusingLocker) Extend(context.Context, string, int64) (*lock.Lock, error) {
	return nil, r.err
}

func (r refusingLocker) Unlock(context.Context, string, int64) error { return nil }

// kvLocker is a writer-lock service of the database's own scope: its lock
// record lives in the backend's keyspace and its fencing token is the
// record's create revision, so the restore's fence read check holds.
type kvLocker struct{ b *MVCCBackend }

func (k kvLocker) TryLock(ctx context.Context, key, holderID string, _ time.Duration, _ bool) (*lock.Lock, error) {
	rev, err := k.b.Commit(ctx, nil, map[string][]byte{lock.RecordKey(key): []byte(holderID)}, nil)
	if err != nil {
		return nil, err
	}
	return &lock.Lock{Key: key, HolderID: holderID, FencingToken: rev, AcquireCount: 1}, nil
}

func (k kvLocker) Extend(_ context.Context, key string, token int64) (*lock.Lock, error) {
	return &lock.Lock{Key: key, FencingToken: token, AcquireCount: 1}, nil
}

func (k kvLocker) Unlock(ctx context.Context, key string, _ int64) error {
	_, err := k.b.Commit(ctx, nil, nil, [][]byte{[]byte(lock.RecordKey(key))})
	return err
}

// revFailKV is a service KV whose current revision cannot be read.
type revFailKV struct{ *serviceDouble }

func (revFailKV) CurrentRevision(context.Context) (int64, error) { return 0, errInjected }

func locksOf(svc LockServiceLocker) LockResolver {
	return func() (LockServiceLocker, error) { return svc, nil }
}

func mustPageKey(t *testing.T, db string, pgno uint32) string {
	t.Helper()
	k, err := PageKey(db, pgno)
	if err != nil {
		t.Fatalf("PageKey: %v", err)
	}
	return string(k)
}

func mustMetaKey(t *testing.T, db string) string {
	t.Helper()
	k, err := MetaKey(db)
	if err != nil {
		t.Fatalf("MetaKey: %v", err)
	}
	return string(k)
}

// restoreFixture seeds app.db at a target revision, overwrites it after,
// and returns the guard's services with the target revision.
func restoreFixture(t *testing.T) (*ServiceBackend, *serviceDouble, int64) {
	t.Helper()
	sb, d := newServiceBackend(t)
	s := newTestStore(t, sb, "app.db")
	target := seed(t, s, 0x01, 0x02)
	txn := begin(t, s)
	writePages(t, txn, 0x11, 0x12, 0x13)
	commit(t, txn)
	return sb, d, target
}

func TestGuardMVCC(t *testing.T) {
	if got := GuardMVCC(nil, nil, nil); got != nil {
		t.Fatalf("GuardMVCC(nil) = %v, want nil", got)
	}
	g := GuardMVCC(&fakeMVCC{}, nil, nil)
	guarded, ok := g.(*GuardedMVCC)
	if !ok {
		t.Fatalf("GuardMVCC returned %T, want *GuardedMVCC", g)
	}
	if guarded.txn != nil {
		t.Fatal("a nil transaction service became a restore service")
	}
	if again := GuardMVCC(g, nil, nil); again != g {
		t.Fatal("an already guarded service was wrapped again")
	}
}

func TestGuardedMVCCRefusesSQLiteKeyWrites(t *testing.T) {
	ctx := t.Context()
	page := mustPageKey(t, "app.db", 1)
	var mode writemode.Mode
	writes := map[string]func(*GuardedMVCC, string) error{
		"Put":         func(g *GuardedMVCC, k string) error { return g.Put(ctx, k, []byte("v")) },
		"PutWithMode": func(g *GuardedMVCC, k string) error { return g.PutWithMode(ctx, k, []byte("v"), mode) },
		"PutIfAbsent": func(g *GuardedMVCC, k string) error {
			_, err := g.PutIfAbsent(ctx, k, []byte("v"))
			return err
		},
		"CompareAndSwap": func(g *GuardedMVCC, k string) error {
			_, err := g.CompareAndSwap(ctx, k, []byte("a"), []byte("b"))
			return err
		},
		"Delete":         func(g *GuardedMVCC, k string) error { return g.Delete(ctx, k) },
		"DeleteWithMode": func(g *GuardedMVCC, k string) error { return g.DeleteWithMode(ctx, k, mode) },
		"CompareAndDelete": func(g *GuardedMVCC, k string) error {
			_, err := g.CompareAndDelete(ctx, k, []byte("a"))
			return err
		},
		"PutWithLease": func(g *GuardedMVCC, k string) error {
			_, err := g.PutWithLease(ctx, k, []byte("v"), 1)
			return err
		},
		"PutWithLeaseAndMode": func(g *GuardedMVCC, k string) error {
			_, err := g.PutWithLeaseAndMode(ctx, k, []byte("v"), 1, mode)
			return err
		},
	}
	for name, write := range writes {
		t.Run(name, func(t *testing.T) {
			f := &fakeMVCC{}
			g := NewGuardedMVCC(f, nil, nil, nil)
			if err := write(g, page); err == nil {
				t.Fatal("a SQLite page key write was accepted")
			}
			if len(f.writes) != 0 {
				t.Fatalf("a refused write reached the wrapped service: %q", f.writes)
			}
			if err := write(g, "app/k"); err != nil {
				t.Fatalf("a plain key write = %v", err)
			}
			if !slices.Equal(f.writes, []string{"app/k"}) {
				t.Fatalf("wrapped service writes = %q, want the plain key", f.writes)
			}
		})
	}
}

func TestGuardedMVCCEntityWritesDelegate(t *testing.T) {
	ctx := t.Context()
	f := &fakeMVCC{}
	g := NewGuardedMVCC(f, nil, nil, nil)
	if _, err := g.PutEntity(ctx, nil); err != nil {
		t.Fatalf("PutEntity(nil) = %v", err)
	}
	if _, err := g.DeleteEntity(ctx, nil); err != nil {
		t.Fatalf("DeleteEntity(nil) = %v", err)
	}
	if _, err := g.PutEntity(ctx, &service.PutEntityRequest{ID: "e1"}); err != nil {
		t.Fatalf("PutEntity = %v", err)
	}
	if _, err := g.DeleteEntity(ctx, &service.DeleteEntityRequest{ID: "e1"}); err != nil {
		t.Fatalf("DeleteEntity = %v", err)
	}
	if len(f.writes) != 4 {
		t.Fatalf("entity writes delegated = %d, want 4", len(f.writes))
	}
}

func TestGuardedMVCCForwarders(t *testing.T) {
	ctx := t.Context()

	t.Run("a bare service refuses or defaults", func(t *testing.T) {
		g := NewGuardedMVCC(&fakeMVCC{}, nil, nil, nil)
		var unsupported *service.PrefixMoveUnsupportedError
		if _, err := g.MovePrefix(ctx, &service.MovePrefixRequest{}); !errors.As(err, &unsupported) {
			t.Fatalf("MovePrefix = %v, want PrefixMoveUnsupportedError", err)
		}
		if !g.KeepsRevisionHistory() {
			t.Fatal("a service that does not report history was said to drop it")
		}
		if p, err := g.CompactionPolicy(ctx); p != nil || err != nil {
			t.Fatalf("CompactionPolicy = %v, %v, want nil, nil", p, err)
		}
		var unavailable *service.CompactionPolicyUnavailableError
		if err := g.SetCompactionPolicy(ctx, &compaction.Policy{}); !errors.As(err, &unavailable) {
			t.Fatalf("SetCompactionPolicy = %v, want CompactionPolicyUnavailableError", err)
		}
	})

	t.Run("a capable service is forwarded to", func(t *testing.T) {
		f := &fullMVCC{fakeMVCC: &fakeMVCC{}}
		g := NewGuardedMVCC(f, nil, nil, nil)
		if rev, err := g.MovePrefix(ctx, &service.MovePrefixRequest{}); rev != 7 || err != nil {
			t.Fatalf("MovePrefix = %d, %v, want 7, nil", rev, err)
		}
		if g.KeepsRevisionHistory() {
			t.Fatal("the wrapped service's KeepsRevisionHistory was not forwarded")
		}
		want := &compaction.Policy{}
		if err := g.SetCompactionPolicy(ctx, want); err != nil {
			t.Fatalf("SetCompactionPolicy = %v", err)
		}
		if p, err := g.CompactionPolicy(ctx); p != want || err != nil {
			t.Fatalf("CompactionPolicy = %v, %v, want the policy set", p, err)
		}
	})
}

func TestGuardedMVCCRestoreDryRun(t *testing.T) {
	ctx := t.Context()

	t.Run("a nil request is delegated", func(t *testing.T) {
		f := &fakeMVCC{}
		g := NewGuardedMVCC(f, nil, nil, nil)
		if res, err := g.RestoreToRevision(ctx, nil); res != nil || err != nil {
			t.Fatalf("RestoreToRevision(nil) = %v, %v", res, err)
		}
		if len(f.reqs) != 1 || f.reqs[0] != nil {
			t.Fatalf("the nil request was not delegated: %v", f.reqs)
		}
	})

	t.Run("a plan error is returned", func(t *testing.T) {
		f := &fakeMVCC{planErr: errInjected}
		g := NewGuardedMVCC(f, nil, nil, nil)
		if _, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: 1, Prefix: "app", DryRun: true}); !errors.Is(err, errInjected) {
			t.Fatalf("dry run = %v, want the plan error", err)
		}
	})

	t.Run("a plan without databases is returned as is", func(t *testing.T) {
		plan := &service.RestoreRevisionResult{Revision: 1, Changes: []service.RestoreKeyChange{{Key: "app/k"}}}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan}, nil, nil, nil)
		res, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: 1, Prefix: "app", DryRun: true})
		if err != nil || res != plan {
			t.Fatalf("dry run = %v, %v, want the wrapped plan", res, err)
		}
	})

	t.Run("a database without services is refused", func(t *testing.T) {
		plan := &service.RestoreRevisionResult{Revision: 1, Changes: []service.RestoreKeyChange{{Key: mustPageKey(t, "app.db", 1)}}}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan}, nil, nil, nil)
		if _, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: 1, Prefix: "sqlite/", DryRun: true}); !errors.Is(err, ErrRestoreUnsupported) {
			t.Fatalf("dry run = %v, want ErrRestoreUnsupported", err)
		}
	})

	t.Run("a database is priced as its whole image", func(t *testing.T) {
		_, d, target := restoreFixture(t)
		plan := &service.RestoreRevisionResult{Revision: target, Skipped: 2, Changes: []service.RestoreKeyChange{
			{Key: "app/k"},
			{Key: mustPageKey(t, "app.db", 3), Action: service.RestoreActionRevert},
		}}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan}, d, d, nil)
		res, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "", Keys: []string{"x"}, DryRun: true})
		if err != nil {
			t.Fatalf("dry run: %v", err)
		}
		want := []string{"app/k", mustMetaKey(t, "app.db"), mustPageKey(t, "app.db", 1), mustPageKey(t, "app.db", 2)}
		var got []string
		for _, c := range res.Changes {
			got = append(got, c.Key)
		}
		if !slices.Equal(got, want) || res.Skipped != 2 || res.Applied != 0 {
			t.Fatalf("priced plan keys = %q (skipped %d, applied %d), want %q", got, res.Skipped, res.Applied, want)
		}
		if len(plan.Changes) != 2 {
			t.Fatal("pricing rewrote the wrapped service's plan in place")
		}
	})

	t.Run("an unreadable image fails", func(t *testing.T) {
		_, d, _ := restoreFixture(t)
		rev, err := d.b.Commit(ctx, nil, map[string][]byte{mustMetaKey(t, "app.db"): []byte("junk")}, nil)
		if err != nil {
			t.Fatalf("Commit corrupt meta: %v", err)
		}
		plan := &service.RestoreRevisionResult{Revision: rev, Changes: []service.RestoreKeyChange{{Key: mustPageKey(t, "app.db", 1)}}}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan}, d, d, nil)
		if _, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: rev, Prefix: "sqlite/", DryRun: true}); err == nil {
			t.Fatal("a dry run over a corrupt meta priced the database")
		}
	})
}

func TestGuardedMVCCRestoreWithoutServices(t *testing.T) {
	ctx := t.Context()
	req := &service.RestoreRevisionRequest{Revision: 1, Prefix: "app"}

	t.Run("a plan error is returned", func(t *testing.T) {
		g := NewGuardedMVCC(&fakeMVCC{planErr: errInjected}, nil, nil, nil)
		if _, err := g.RestoreToRevision(ctx, req); !errors.Is(err, errInjected) {
			t.Fatalf("restore = %v, want the plan error", err)
		}
	})

	t.Run("a database is refused before anything is written", func(t *testing.T) {
		f := &fakeMVCC{plan: &service.RestoreRevisionResult{Changes: []service.RestoreKeyChange{{Key: "app/k"}, {Key: mustPageKey(t, "app.db", 1)}}}}
		g := NewGuardedMVCC(f, nil, nil, nil)
		if _, err := g.RestoreToRevision(ctx, req); !errors.Is(err, ErrRestoreUnsupported) {
			t.Fatalf("restore = %v, want ErrRestoreUnsupported", err)
		}
		if len(f.applied()) != 0 {
			t.Fatal("a refused restore applied keys")
		}
	})

	t.Run("other keys restore by name", func(t *testing.T) {
		f := &fakeMVCC{plan: &service.RestoreRevisionResult{Revision: 1, Skipped: 3, Changes: []service.RestoreKeyChange{{Key: "app/a"}, {Key: "app/b"}}}}
		g := NewGuardedMVCC(f, nil, nil, nil)
		res, err := g.RestoreToRevision(ctx, req)
		if err != nil {
			t.Fatalf("restore: %v", err)
		}
		if res.Applied != 2 || res.Skipped != 3 || res.Conflicted != 0 {
			t.Fatalf("result = %+v, want 2 applied, 3 skipped", res)
		}
		applied := f.applied()
		if len(applied) != 1 || applied[0].Prefix != "" || !slices.Equal(applied[0].Keys, []string{"app/a", "app/b"}) {
			t.Fatalf("delegated apply = %+v, want the plan's keys and no prefix", applied)
		}
	})

	t.Run("an apply error is returned", func(t *testing.T) {
		f := &fakeMVCC{applyErr: errInjected, plan: &service.RestoreRevisionResult{Changes: []service.RestoreKeyChange{{Key: "app/a"}}}}
		g := NewGuardedMVCC(f, nil, nil, nil)
		if _, err := g.RestoreToRevision(ctx, req); !errors.Is(err, errInjected) {
			t.Fatalf("restore = %v, want the apply error", err)
		}
	})
}

func TestGuardedMVCCRestoreDatabases(t *testing.T) {
	ctx := t.Context()
	twoKeyPlan := func(t *testing.T, rev int64) *service.RestoreRevisionResult {
		return &service.RestoreRevisionResult{Revision: rev, Changes: []service.RestoreKeyChange{
			{Key: "app/k", Action: service.RestoreActionDelete},
			{Key: mustPageKey(t, "app.db", 3), Action: service.RestoreActionRevert},
		}}
	}

	t.Run("restores the database image and the other keys", func(t *testing.T) {
		sb, d, target := restoreFixture(t)
		f := &fakeMVCC{plan: twoKeyPlan(t, target)}
		g := NewGuardedMVCC(f, d, d, locksOf(kvLocker{b: d.b}))
		res, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "app"})
		if err != nil {
			t.Fatalf("restore: %v", err)
		}
		// One other key plus the meta and two pages of the image.
		if res.Applied != 4 || res.Conflicted != 0 || len(res.Changes) != 4 {
			t.Fatalf("result = %+v, want 4 applied, no conflicts", res)
		}
		if got := readAll(t, begin(t, newTestStore(t, sb, "app.db"))); !bytes.Equal(got, pagesOf(0x01, 0x02)) {
			t.Fatal("the restored database does not read back the target image")
		}
		// Without Force the other key is swapped against the plan's
		// FromRevision here, never planned again by the inner service.
		if applied := f.applied(); len(applied) != 0 {
			t.Fatalf("delegated apply = %+v, want none", applied)
		}
	})

	t.Run("a forced restore overwrites", func(t *testing.T) {
		sb, d, target := restoreFixture(t)
		g := NewGuardedMVCC(&fakeMVCC{plan: twoKeyPlan(t, target)}, d, d, locksOf(kvLocker{b: d.b}))
		if _, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "app", Force: true}); err != nil {
			t.Fatalf("forced restore: %v", err)
		}
		if got := readAll(t, begin(t, newTestStore(t, sb, "app.db"))); !bytes.Equal(got, pagesOf(0x01, 0x02)) {
			t.Fatal("the forced restore does not read back the target image")
		}
	})

	t.Run("a held writer lock is a conflict", func(t *testing.T) {
		_, d, target := restoreFixture(t)
		g := NewGuardedMVCC(&fakeMVCC{plan: twoKeyPlan(t, target)}, d, d, locksOf(refusingLocker{err: &lock.LockHeldError{Key: "app.db"}}))
		res, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "app"})
		if err != nil {
			t.Fatalf("restore: %v", err)
		}
		if res.Applied != 1 || res.Conflicted != 3 || len(res.Conflicts) != 3 {
			t.Fatalf("result = %+v, want the other key applied and the 3 image keys conflicted", res)
		}
	})

	t.Run("a failed database is a partial restore", func(t *testing.T) {
		sb, d, target := restoreFixture(t)
		// other.db is created after the target, so the restore removes it.
		seed(t, newTestStore(t, sb, "other.db"), 0x21)
		plan := twoKeyPlan(t, target)
		plan.Changes = append(plan.Changes, service.RestoreKeyChange{Key: mustPageKey(t, "other.db", 1)})
		g := NewGuardedMVCC(&fakeMVCC{plan: plan}, d, d, locksOf(refusingLocker{err: errInjected}))
		_, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "app"})
		var partial *service.RestorePartialError
		if !errors.As(err, &partial) {
			t.Fatalf("restore = %v, want a RestorePartialError", err)
		}
		// app.db's outcome is unknown; other.db (its removal) was never
		// attempted.
		if len(partial.Unwritten) != 1 || partial.Unwritten[0].Key != mustMetaKey(t, "other.db") {
			t.Fatalf("unwritten = %+v, want only other.db's meta", partial.Unwritten)
		}
	})

	t.Run("a forced restore over a held lock is a partial restore", func(t *testing.T) {
		_, d, target := restoreFixture(t)
		g := NewGuardedMVCC(&fakeMVCC{plan: twoKeyPlan(t, target)}, d, d, locksOf(refusingLocker{err: &lock.LockHeldError{Key: "app.db"}}))
		_, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "app", Force: true})
		var partial *service.RestorePartialError
		if !errors.As(err, &partial) || len(partial.Unwritten) != 0 {
			t.Fatalf("forced restore = %v, want a RestorePartialError with nothing proven unwritten", err)
		}
	})

	t.Run("a plan without databases restores the other keys by name", func(t *testing.T) {
		_, d, target := restoreFixture(t)
		f := &fakeMVCC{plan: &service.RestoreRevisionResult{Revision: target, Changes: []service.RestoreKeyChange{{Key: "app/k"}}}}
		g := NewGuardedMVCC(f, d, d, nil)
		res, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "app", Force: true})
		if err != nil || res.Applied != 1 {
			t.Fatalf("restore = %+v, %v, want 1 applied", res, err)
		}
		f.applyErr = errInjected
		if _, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "app", Force: true}); !errors.Is(err, errInjected) {
			t.Fatalf("restore = %v, want the apply error", err)
		}
	})

	refusals := []struct {
		name  string
		kv    func(*serviceDouble) ServiceKV
		f     func(*testing.T, int64) *fakeMVCC
		locks LockResolver
	}{
		{
			name:  "an unreadable current revision",
			kv:    func(d *serviceDouble) ServiceKV { return revFailKV{d} },
			locks: locksOf(svcLocker{l: newMemLocker()}),
		},
		{
			name:  "a plan error",
			f:     func(*testing.T, int64) *fakeMVCC { return &fakeMVCC{planErr: errInjected} },
			locks: locksOf(svcLocker{l: newMemLocker()}),
		},
		{
			name: "no lock service",
		},
		{
			name:  "a lock service error",
			locks: func() (LockServiceLocker, error) { return nil, errInjected },
		},
		{
			name:  "a nil lock service",
			locks: locksOf(nil),
		},
		{
			name: "an other key with no value at the target",
			f: func(t *testing.T, rev int64) *fakeMVCC {
				plan := twoKeyPlan(t, rev)
				plan.Changes[0].Action = service.RestoreActionRevert
				return &fakeMVCC{plan: plan}
			},
			locks: locksOf(svcLocker{l: newMemLocker()}),
		},
	}
	for _, tc := range refusals {
		t.Run("refuses "+tc.name, func(t *testing.T) {
			sb, d, target := restoreFixture(t)
			before := revOf(t, sb)
			f := &fakeMVCC{plan: twoKeyPlan(t, target)}
			if tc.f != nil {
				f = tc.f(t, target)
			}
			var kv ServiceKV = d
			if tc.kv != nil {
				kv = tc.kv(d)
			}
			g := NewGuardedMVCC(f, kv, d, tc.locks)
			res, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "app"})
			if err == nil {
				t.Fatalf("restore = %+v, want a refusal", res)
			}
			var partial *service.RestorePartialError
			if errors.As(err, &partial) {
				t.Fatalf("a refusal before any write is a partial error: %v", err)
			}
			if revOf(t, sb) != before {
				t.Fatal("a refused restore wrote to the store")
			}
		})
	}
}

func TestUnwrittenChangesKeepsOnlySkippedDatabases(t *testing.T) {
	changes := []service.RestoreKeyChange{
		{Key: "app/k"},
		{Key: mustPageKey(t, "a.db", 1)},
		{Key: mustPageKey(t, "b.db", 1)},
		{Key: mustPageKey(t, "c.db", 1)},
	}
	got := unwrittenChanges(changes, []string{"c.db"}, map[string]bool{"a.db": true})
	if len(got) != 2 || got[0].Key != changes[1].Key || got[1].Key != changes[3].Key {
		t.Fatalf("unwritten = %+v, want a.db and c.db only", got)
	}
}

// TestGuardedMVCCRestoreOtherKeysPartialKeepsCharge proves that a restore
// whose keys outside sqlite/ fail part way, after some of them committed,
// never names those keys unwritten. The server's quota wrapper
// (quotaMVCCService.RestoreToRevision) reserves the bytes of the priced plan
// and, on failure, releases the bytes of a *service.RestorePartialError's
// Unwritten (capped at the reservation) or else the whole reservation; the
// tenant must stay charged for every key that may have committed.
func TestGuardedMVCCRestoreOtherKeysPartialKeepsCharge(t *testing.T) {
	ctx := t.Context()
	otherKeys := func() []service.RestoreKeyChange {
		return []service.RestoreKeyChange{
			{Key: "app/j", Action: service.RestoreActionRevert, ValueBytes: 300},
			{Key: "app/k", Action: service.RestoreActionRecreate, ValueBytes: 500},
		}
	}
	const otherBytes = 800
	// The inner restore committed app/j and then failed on app/k.
	applyErr := func() error {
		return &service.RestoreApplyError{Key: "app/k", Action: service.RestoreActionRecreate, Applied: 1, Err: errInjected}
	}
	// charged is what the quota wrapper keeps of its reservation for req
	// after the restore failed with err.
	charged := func(t *testing.T, g *GuardedMVCC, req service.RestoreRevisionRequest, err error) int64 {
		t.Helper()
		req.DryRun = true
		priced, perr := g.RestoreToRevision(ctx, &req)
		if perr != nil {
			t.Fatalf("pricing dry run: %v", perr)
		}
		var reserved int64
		for _, c := range priced.Changes {
			reserved += c.ValueBytes
		}
		release := reserved
		var partial *service.RestorePartialError
		if errors.As(err, &partial) {
			release = 0
			for _, c := range partial.Unwritten {
				release += c.ValueBytes
			}
			release = min(release, reserved)
		}
		return reserved - release
	}
	check := func(t *testing.T, g *GuardedMVCC, req service.RestoreRevisionRequest, wantUnwritten []string) {
		t.Helper()
		_, err := g.RestoreToRevision(ctx, &req)
		var partial *service.RestorePartialError
		if !errors.As(err, &partial) {
			t.Fatalf("restore = %v, want a RestorePartialError", err)
		}
		var apply *service.RestoreApplyError
		if !errors.As(err, &apply) || !errors.Is(err, errInjected) {
			t.Fatalf("restore = %v, want the inner RestoreApplyError still in the chain", err)
		}
		var got []string
		for _, c := range partial.Unwritten {
			got = append(got, c.Key)
		}
		if !slices.Equal(got, wantUnwritten) {
			t.Fatalf("unwritten = %q, want %q", got, wantUnwritten)
		}
		if c := charged(t, g, req, err); c < otherBytes {
			t.Fatalf("the tenant stays charged %d bytes, less than the %d of the keys that may have committed", c, otherBytes)
		}
	}

	t.Run("with a database, only the database changes are unwritten", func(t *testing.T) {
		sb, d, target := restoreFixture(t)
		plan := &service.RestoreRevisionResult{Revision: target, Changes: append(otherKeys(),
			service.RestoreKeyChange{Key: mustPageKey(t, "app.db", 3), Action: service.RestoreActionRevert})}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan, applyErr: applyErr()}, d, d, locksOf(kvLocker{b: d.b}))
		before := revOf(t, sb)
		// Force: a restore without it applies the other keys itself, with
		// the plan's FromRevision, and never reaches the inner apply.
		check(t, g, service.RestoreRevisionRequest{Revision: target, Prefix: "app", Force: true},
			[]string{mustMetaKey(t, "app.db"), mustPageKey(t, "app.db", 1), mustPageKey(t, "app.db", 2)})
		if revOf(t, sb) != before {
			t.Fatal("a database was written after the other keys failed")
		}
	})

	t.Run("without a database, nothing is unwritten", func(t *testing.T) {
		_, d, target := restoreFixture(t)
		plan := &service.RestoreRevisionResult{Revision: target, Changes: otherKeys()}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan, applyErr: applyErr()}, d, d, nil)
		check(t, g, service.RestoreRevisionRequest{Revision: target, Prefix: "app", Force: true}, nil)
	})

	t.Run("without services, nothing is unwritten", func(t *testing.T) {
		plan := &service.RestoreRevisionResult{Revision: 1, Changes: otherKeys()}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan, applyErr: applyErr()}, nil, nil, nil)
		check(t, g, service.RestoreRevisionRequest{Revision: 1, Prefix: "app"}, nil)
	})
}

// TestGuardedMVCCRestorePreviewActions proves that the restore preview names
// what restoring a database whole does to it: a database the restore removes
// is a removal, one it brings back is a recreate, and one absent at both the
// target and now lists nothing.
func TestGuardedMVCCRestorePreviewActions(t *testing.T) {
	ctx := t.Context()

	t.Run("a database created after the target is a removal", func(t *testing.T) {
		sb, d, target := restoreFixture(t)
		seed(t, newTestStore(t, sb, "new.db"), 0x31, 0x32)
		plan := &service.RestoreRevisionResult{Revision: target, Changes: []service.RestoreKeyChange{
			{Key: mustMetaKey(t, "new.db"), Action: service.RestoreActionDelete},
			{Key: mustPageKey(t, "new.db", 1), Action: service.RestoreActionDelete},
			{Key: mustPageKey(t, "new.db", 2), Action: service.RestoreActionDelete},
		}}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan}, d, d, locksOf(kvLocker{b: d.b}))
		want := []service.RestoreKeyChange{{Key: mustMetaKey(t, "new.db"), Action: service.RestoreActionDelete}}
		preview, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "sqlite/", DryRun: true})
		if err != nil {
			t.Fatalf("dry run: %v", err)
		}
		if !slices.Equal(preview.Changes, want) {
			t.Fatalf("preview = %+v, want %+v", preview.Changes, want)
		}
		res, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "sqlite/"})
		if err != nil {
			t.Fatalf("restore: %v", err)
		}
		if !slices.Equal(res.Changes, want) || res.Applied != 1 {
			t.Fatalf("restore = %+v, want the removal applied", res)
		}
		if _, found, err := sb.GetAt(ctx, []byte(mustMetaKey(t, "new.db")), revOf(t, sb)); err != nil || found {
			t.Fatalf("new.db meta after the restore: found %v, err %v, want removed", found, err)
		}
	})

	t.Run("a database removed since the target is a recreate", func(t *testing.T) {
		sb, d := newServiceBackend(t)
		s := newTestStore(t, sb, "app.db")
		empty := revOf(t, sb)
		target := seed(t, s, 0x01, 0x02)
		if _, err := s.RestoreToRevision(ctx, empty); err != nil {
			t.Fatalf("remove app.db: %v", err)
		}
		plan := &service.RestoreRevisionResult{Revision: target, Changes: []service.RestoreKeyChange{
			{Key: mustMetaKey(t, "app.db"), Action: service.RestoreActionRecreate},
		}}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan}, d, d, nil)
		preview, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "sqlite/", DryRun: true})
		if err != nil {
			t.Fatalf("dry run: %v", err)
		}
		wantKeys := []string{mustMetaKey(t, "app.db"), mustPageKey(t, "app.db", 1), mustPageKey(t, "app.db", 2)}
		var gotKeys []string
		for _, c := range preview.Changes {
			gotKeys = append(gotKeys, c.Key)
			if c.Action != service.RestoreActionRecreate || c.ToRevision != target || c.ValueBytes <= 0 {
				t.Fatalf("preview change %+v, want a recreate to revision %d with its bytes", c, target)
			}
		}
		if !slices.Equal(gotKeys, wantKeys) {
			t.Fatalf("preview keys = %q, want %q", gotKeys, wantKeys)
		}
	})

	// A sqlite/ name with no meta at the target or now holds no database:
	// its keys are ordinary keys and pass through as planned.
	t.Run("keys of a name with no database at the target or now pass through", func(t *testing.T) {
		_, d, target := restoreFixture(t)
		plan := &service.RestoreRevisionResult{Revision: target, Changes: []service.RestoreKeyChange{
			{Key: "app/k"},
			{Key: mustPageKey(t, "ghost.db", 1), Action: service.RestoreActionDelete},
		}}
		g := NewGuardedMVCC(&fakeMVCC{plan: plan}, d, d, nil)
		preview, err := g.RestoreToRevision(ctx, &service.RestoreRevisionRequest{Revision: target, Prefix: "", Keys: []string{"x"}, DryRun: true})
		if err != nil {
			t.Fatalf("dry run: %v", err)
		}
		if want := plan.Changes; !slices.Equal(preview.Changes, want) {
			t.Fatalf("preview = %+v, want %+v", preview.Changes, want)
		}
	})
}
