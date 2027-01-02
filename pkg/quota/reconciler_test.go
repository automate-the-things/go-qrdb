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

package quota

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestNewReconciler_Validation(t *testing.T) {
	fu := newFakeUsage()
	a := newTestAccountant(t, fu)
	list := func(context.Context) ([]StorageTenant, error) { return nil, nil }
	set := func(context.Context, string, int64) error { return nil }

	if _, err := NewReconciler(ReconcilerConfig{Tenants: list, SetUsage: set}); !errors.Is(err, ErrNilAccountant) {
		t.Fatalf("expected ErrNilAccountant, got %v", err)
	}
	if _, err := NewReconciler(ReconcilerConfig{Accountant: a, SetUsage: set}); !errors.Is(err, ErrNilTenantLister) {
		t.Fatalf("expected ErrNilTenantLister, got %v", err)
	}
	if _, err := NewReconciler(ReconcilerConfig{Accountant: a, Tenants: list}); !errors.Is(err, ErrNilUsageSetter) {
		t.Fatalf("expected ErrNilUsageSetter, got %v", err)
	}
	r, err := NewReconciler(ReconcilerConfig{Accountant: a, Tenants: list, SetUsage: set})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	if r.interval != DefaultReconcileInterval {
		t.Fatalf("interval = %v, want default %v", r.interval, DefaultReconcileInterval)
	}
}

func TestDirSize(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.dat"), make([]byte, 100), 0o600); err != nil {
		t.Fatal(err)
	}
	sub := filepath.Join(root, "sub")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "b.dat"), make([]byte, 250), 0o600); err != nil {
		t.Fatal(err)
	}
	size, err := dirSize(root)
	if err != nil {
		t.Fatalf("dirSize: %v", err)
	}
	if size != 350 {
		t.Fatalf("size = %d, want 350", size)
	}
}

func TestDirSize_MissingRoot(t *testing.T) {
	size, err := dirSize(filepath.Join(t.TempDir(), "does-not-exist"))
	if err != nil {
		t.Fatalf("dirSize missing root: %v", err)
	}
	if size != 0 {
		t.Fatalf("size = %d, want 0", size)
	}
}

func TestReconciler_CorrectsVolumeTenant(t *testing.T) {
	// Lay down 300 bytes of real data under the tenant's DataRoot.
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "data.bin"), make([]byte, 300), 0o600); err != nil {
		t.Fatal(err)
	}

	fu := newFakeUsage()
	// Deliberately wrong persisted counter that the reconciler must correct.
	fu.current["vol"] = 9999
	a := newTestAccountant(t, fu)

	rec, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Interval:   time.Hour, // irrelevant; we drive runOnce directly
		Tenants: func(context.Context) ([]StorageTenant, error) {
			return []StorageTenant{{ID: "vol", DataRoot: root, Volume: true}}, nil
		},
		SetUsage: fu.flushSet,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}

	rec.runOnce(context.Background())

	if got := fu.persisted("vol"); got != 300 {
		t.Fatalf("persisted = %d, want 300 (corrected to true on-disk size)", got)
	}
	if got := a.Usage("vol"); got != 300 {
		t.Fatalf("accountant base = %d, want 300", got)
	}
}

func TestReconciler_SkipsPrefixTenant(t *testing.T) {
	fu := newFakeUsage()
	fu.current["pfx"] = 123
	a := newTestAccountant(t, fu)
	// Accumulate a pending delta for the prefix tenant; the reconciler flushes
	// it (the documented approximation) but does NOT overwrite via SetUsage.
	if err := a.Reserve(context.Background(), "pfx", 0, 40); err != nil {
		t.Fatalf("reserve: %v", err)
	}

	setCalled := false
	rec, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Tenants: func(context.Context) ([]StorageTenant, error) {
			return []StorageTenant{{ID: "pfx", Volume: false}}, nil
		},
		SetUsage: func(ctx context.Context, id string, b int64) error {
			setCalled = true
			return fu.flushSet(ctx, id, b)
		},
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	rec.runOnce(context.Background())

	if setCalled {
		t.Fatal("SetUsage must not be called for prefix tenants")
	}
	// The pending delta was flushed: 123 + 40 = 163.
	if got := fu.persisted("pfx"); got != 163 {
		t.Fatalf("persisted = %d, want 163 (flushed accumulator)", got)
	}
}

func TestReconciler_RunFinalFlushOnCancel(t *testing.T) {
	fu := newFakeUsage()
	a := newTestAccountant(t, fu)
	if err := a.Reserve(context.Background(), "t1", 0, 77); err != nil {
		t.Fatalf("reserve: %v", err)
	}
	rec, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Interval:   time.Hour,
		Tenants:    func(context.Context) ([]StorageTenant, error) { return nil, nil },
		SetUsage:   fu.flushSet,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { rec.Run(ctx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after cancel")
	}
	if got := fu.persisted("t1"); got != 77 {
		t.Fatalf("persisted after final flush = %d, want 77", got)
	}
}

func TestReconciler_RunTicks(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), make([]byte, 42), 0o600); err != nil {
		t.Fatal(err)
	}
	fu := newFakeUsage()
	fu.current["vol"] = 0
	a := newTestAccountant(t, fu)
	rec, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Interval:   20 * time.Millisecond,
		Tenants: func(context.Context) ([]StorageTenant, error) {
			return []StorageTenant{{ID: "vol", DataRoot: root, Volume: true}}, nil
		},
		SetUsage: fu.flushSet,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go rec.Run(ctx)

	deadline := time.After(2 * time.Second)
	for {
		if fu.persisted("vol") == 42 {
			return
		}
		select {
		case <-deadline:
			t.Fatalf("reconciler never corrected usage; persisted = %d", fu.persisted("vol"))
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// flushSet overwrites the persisted counter (used as the reconciler SetUsage).
func (f *fakeUsage) flushSet(_ context.Context, tenantID string, bytes int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.current[tenantID] = bytes
	return nil
}

// TestReconciler_RunOnceExported verifies the exported RunOnce drives a cycle.
func TestReconciler_RunOnceExported(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), make([]byte, 64), 0o600); err != nil {
		t.Fatal(err)
	}
	fu := newFakeUsage()
	a := newTestAccountant(t, fu)
	rec, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Tenants: func(context.Context) ([]StorageTenant, error) {
			return []StorageTenant{{ID: "vol", DataRoot: root, Volume: true}}, nil
		},
		SetUsage: fu.flushSet,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	rec.RunOnce(context.Background())
	if got := fu.persisted("vol"); got != 64 {
		t.Fatalf("persisted = %d, want 64", got)
	}
}

// TestReconciler_TenantEnumerationError: a cycle whose tenant lister fails ends
// cleanly.
func TestReconciler_TenantEnumerationError(t *testing.T) {
	fu := newFakeUsage()
	a := newTestAccountant(t, fu)
	rec, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Tenants: func(context.Context) ([]StorageTenant, error) {
			return nil, errors.New("enumeration boom")
		},
		SetUsage: fu.flushSet,
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	// Must not panic and must return cleanly despite the enumeration error.
	rec.RunOnce(context.Background())
}

// TestReconciler_SetUsageError: when persisting a volume tenant's corrected
// usage fails, its base stays as it was.
func TestReconciler_SetUsageError(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), make([]byte, 128), 0o600); err != nil {
		t.Fatal(err)
	}
	fu := newFakeUsage()
	a := newTestAccountant(t, fu)
	rec, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Tenants: func(context.Context) ([]StorageTenant, error) {
			return []StorageTenant{{ID: "vol", DataRoot: root, Volume: true}}, nil
		},
		SetUsage: func(context.Context, string, int64) error {
			return errors.New("persist boom")
		},
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	rec.RunOnce(context.Background())
	// The base must NOT have been realigned because SetUsage failed.
	if got := a.Usage("vol"); got != 0 {
		t.Fatalf("usage = %d, want 0 (SetUsage failed, base unchanged)", got)
	}
}

// TestReconciler_VolumeTenantWithoutDataRootSkipped: a volume tenant with an
// empty DataRoot is skipped, as a prefix tenant is.
func TestReconciler_VolumeTenantWithoutDataRootSkipped(t *testing.T) {
	fu := newFakeUsage()
	a := newTestAccountant(t, fu)
	setCalled := false
	rec, err := NewReconciler(ReconcilerConfig{
		Accountant: a,
		Tenants: func(context.Context) ([]StorageTenant, error) {
			return []StorageTenant{{ID: "vol", DataRoot: "", Volume: true}}, nil
		},
		SetUsage: func(ctx context.Context, id string, b int64) error {
			setCalled = true
			return fu.flushSet(ctx, id, b)
		},
	})
	if err != nil {
		t.Fatalf("NewReconciler: %v", err)
	}
	rec.RunOnce(context.Background())
	if setCalled {
		t.Fatal("SetUsage must not be called for a volume tenant without a DataRoot")
	}
}

// TestDirSize_WalkError surfaces a walk error below the root rather than
// silently under-counting: a short total is indistinguishable from an accurate
// one, so a tenant whose usage cannot be read must not look under quota.
//
// The failure is injected through walkDirFn rather than by making a directory
// unreadable, so that it holds for every uid — root walks a mode-0000
// directory successfully (testing-guidelines.md, Fault Injection).
func TestDirSize_WalkError(t *testing.T) {
	root := t.TempDir()
	sentinel := errors.New("read dir: injected")

	orig := walkDirFn
	t.Cleanup(func() { walkDirFn = orig })
	walkDirFn = func(r string, fn fs.WalkDirFunc) error {
		// Report the failure against a child, which is the case dirSize
		// propagates; an error on the root itself is deliberately tolerated.
		return fn(filepath.Join(r, "blocked"), nil, sentinel)
	}

	total, err := dirSize(root)
	if !errors.Is(err, sentinel) {
		t.Fatalf("dirSize error = %v, want the injected walk error", err)
	}
	if total != 0 {
		t.Fatalf("dirSize total = %d on a failed walk, want 0", total)
	}
}
