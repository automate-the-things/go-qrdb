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

package tenantobjects

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objmemory "github.com/jeremyhahn/go-objstore/pkg/memory"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
)

// nextRetirer records the tenants whose home it was asked to retire.
type nextRetirer struct {
	retired []string
	err     error
}

func (n *nextRetirer) RetireTenantHome(_ context.Context, tenantID string) error {
	n.retired = append(n.retired, tenantID)
	return n.err
}

// stuckStore is a memory store that refuses to delete the key stuck.
type stuckStore struct {
	objcommon.Storage
	stuck string
}

func (s *stuckStore) DeleteWithContext(ctx context.Context, key string) error {
	if key == s.stuck {
		return errors.Join(objcommon.ErrPermissionDenied, errors.New("request signed with "+testSecret))
	}
	return s.Storage.DeleteWithContext(ctx, key)
}

// putObjects stores an object under each of keys, as tenantID's.
func putObjects(t *testing.T, store objstore.Store, tenantID string, keys ...string) {
	t.Helper()
	for _, key := range keys {
		if err := store.PutWithContext(t.Context(), Prefix(tenantID)+key, strings.NewReader("v")); err != nil {
			t.Fatal(err)
		}
	}
}

// requireObjects fails unless store holds exactly keys, as tenantID's.
func requireObjects(t *testing.T, store objstore.Store, tenantID string, keys ...string) {
	t.Helper()
	got, err := store.ListWithContext(t.Context(), Prefix(tenantID))
	if err != nil {
		t.Fatal(err)
	}
	want := make([]string, 0, len(keys))
	for _, key := range keys {
		want = append(want, Prefix(tenantID)+key)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("tenant %q has the objects %q, want %q", tenantID, got, want)
	}
}

func TestRetirerDeletesPrefixOnEveryBackend(t *testing.T) {
	own := localBackend("own", filepath.Join(t.TempDir(), "own"))
	own.Tenant = "acme"
	s := mustSet(t, localBackend("disk", filepath.Join(t.TempDir(), "disk")), Backend{Name: "memory", Provider: "memory"}, own)
	for _, name := range []string{"disk", "memory", "own"} {
		putObjects(t, mustFor(t, s, "acme", name), "acme", "a", "dir/b", "dir/deeper/c")
	}

	next := &nextRetirer{}
	r := Retirer{Set: s, Next: next}
	// The second call finds nothing left, which is success.
	for range 2 {
		if err := r.RetireTenantHome(t.Context(), "acme"); err != nil {
			t.Fatalf("RetireTenantHome: %v", err)
		}
		for _, name := range []string{"disk", "memory", "own"} {
			requireObjects(t, mustFor(t, s, "acme", name), "acme")
		}
	}
	if !slices.Equal(next.retired, []string{"acme", "acme"}) {
		t.Fatalf("Next retired %q, want acme each time", next.retired)
	}

	if err := (Retirer{Set: s}).RetireTenantHome(t.Context(), "acme"); err != nil {
		t.Fatalf("RetireTenantHome without a Next: %v", err)
	}
}

func TestRetirerLeavesOtherTenants(t *testing.T) {
	// Another tenant's own backend is not asked: it does not answer, and the
	// deletion goes on.
	closed := &faultyStore{Storage: objmemory.New(), listErr: objcommon.ErrBucketNotFound}
	provider := registerProvider(t, func(objcommon.Credentials) (objcommon.Storage, error) { return closed, nil })
	s := mustSet(t, localBackend("disk", filepath.Join(t.TempDir(), "disk")), Backend{Name: "memory", Provider: "memory"},
		Backend{Name: "globex", Provider: provider, Tenant: "globex"})

	// Ids that start with the deleted one, that it starts with, and that
	// differ from it in case alone.
	others := []string{"acme2", "acme-eu", "acme.eu", "acm", "Acme", "globex"}
	for _, name := range []string{"disk", "memory"} {
		for _, id := range append([]string{"acme"}, others...) {
			putObjects(t, mustFor(t, s, id, name), id, "a", "dir/b")
		}
	}

	if err := (Retirer{Set: s}).RetireTenantHome(t.Context(), "acme"); err != nil {
		t.Fatalf("RetireTenantHome: %v", err)
	}
	for _, name := range []string{"disk", "memory"} {
		requireObjects(t, mustFor(t, s, "acme", name), "acme")
		for _, id := range others {
			requireObjects(t, mustFor(t, s, id, name), id, "a", "dir/b")
		}
	}
}

func TestRetirerUnreachableBackendFailsThenResumes(t *testing.T) {
	root := filepath.Join(t.TempDir(), "disk")
	remote := &faultyStore{Storage: objmemory.New()}
	stuck := &stuckStore{Storage: objmemory.New(), stuck: Prefix("acme") + "b"}
	remoteProvider := registerProvider(t, func(objcommon.Credentials) (objcommon.Storage, error) { return remote, nil })
	stuckProvider := remoteProvider + "-stuck"
	if err := objstore.RegisterProvider(stuckProvider, objstore.ProviderCredentials{},
		func(map[string]string, objcommon.Credentials) (objcommon.Storage, error) { return stuck, nil }); err != nil {
		t.Fatal(err)
	}
	s := mustSet(t, localBackend("disk", root), Backend{Name: "remote", Provider: remoteProvider},
		Backend{Name: "stuck", Provider: stuckProvider}, Backend{Name: "zlast", Provider: "memory"})
	names := []string{"disk", "remote", "stuck", "zlast"}
	for _, name := range names {
		putObjects(t, mustFor(t, s, "acme", name), "acme", "a", "b", "c")
	}

	// The filesystem backend's directory is away, as an unmounted share is.
	away := root + "-away"
	if err := os.Rename(root, away); err != nil {
		t.Fatal(err)
	}
	remote.listErr = errors.Join(objcommon.ErrBucketNotFound, errors.New("request signed with "+testSecret))

	next := &nextRetirer{}
	r := Retirer{Set: s, Next: next}
	err := r.RetireTenantHome(t.Context(), "acme")
	for name, want := range map[string]error{
		"disk": fs.ErrNotExist, "remote": objcommon.ErrBucketNotFound, "stuck": objcommon.ErrPermissionDenied,
	} {
		if !errors.Is(err, want) || !strings.Contains(err.Error(), `"`+name+`"`) {
			t.Errorf("RetireTenantHome = %v, want %v from backend %s", err, want, name)
		}
	}
	var failed *backendError
	if !errors.As(err, &failed) {
		t.Errorf("RetireTenantHome = %v, want a *backendError", err)
	}
	requireNoSecret(t, err)
	if len(next.retired) != 0 {
		t.Fatal("Next ran while objects are left")
	}
	requireAbsent(t, root)
	// A backend behind the failed ones is emptied all the same.
	requireObjects(t, mustFor(t, s, "acme", "zlast"), "acme")

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := r.RetireTenantHome(canceled, "acme"); !errors.Is(err, context.Canceled) || len(next.retired) != 0 {
		t.Fatalf("a canceled call = %v, Next retired %q", err, next.retired)
	}

	if err := os.Rename(away, root); err != nil {
		t.Fatal(err)
	}
	remote.listErr, stuck.stuck = nil, ""
	requireObjects(t, mustFor(t, s, "acme", "disk"), "acme", "a", "b", "c")
	if err := r.RetireTenantHome(t.Context(), "acme"); err != nil {
		t.Fatalf("the second run: %v", err)
	}
	for _, name := range names {
		requireObjects(t, mustFor(t, s, "acme", name), "acme")
	}
	if !slices.Equal(next.retired, []string{"acme"}) {
		t.Fatalf("Next retired %q, want acme once", next.retired)
	}
}

func TestRetirerNilSetPassesThrough(t *testing.T) {
	next := &nextRetirer{err: errors.New("the home is busy")}
	if err := (Retirer{Next: next}).RetireTenantHome(t.Context(), "acme"); !errors.Is(err, next.err) {
		t.Fatalf("RetireTenantHome = %v, want Next's error", err)
	}
	if !slices.Equal(next.retired, []string{"acme"}) {
		t.Fatalf("Next retired %q, want acme once", next.retired)
	}
	if err := (Retirer{}).RetireTenantHome(t.Context(), "acme"); err != nil {
		t.Fatalf("an empty Retirer: %v", err)
	}
}
