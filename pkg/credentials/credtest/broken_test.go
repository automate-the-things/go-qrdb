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

package credtest_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials/credtest"
	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// The tests in this file give the suite backends that break its contract
// and check that it fails each one, naming the defect.

var errFault = errors.New("injected store fault")

// Store operations faultStore reports to its fail function.
const (
	opGet        = "Get"
	opList       = "List"
	opCAS        = "CompareAndSwap"
	opPutAll     = "PutAllIfAllUnchanged"
	opPutAllMeta = "PutAllIfAllUnchanged meta only"
)

// faultStore is a credential store that misbehaves. fail returns the error
// an operation on a key (a List's prefix) fails with, nil to let it
// through; a guarded batch whose only write is a metadata record is
// reported as opPutAllMeta first, then as opPutAll once per written key.
// List leaves out every key ending in "/"+hide, and every key for which
// hidden reports true.
type faultStore struct {
	credentials.Store
	fail   func(op, key string) error
	hide   string
	hidden func(key string) bool
}

func (f *faultStore) check(op, key string) error {
	if f.fail == nil {
		return nil
	}
	return f.fail(op, key)
}

func (f *faultStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := f.check(opGet, key); err != nil {
		return nil, err
	}
	return f.Store.Get(ctx, key)
}

func (f *faultStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := f.check(opList, prefix); err != nil {
		return nil, err
	}
	keys, err := f.Store.List(ctx, prefix)
	if f.hide == "" && f.hidden == nil {
		return keys, err
	}
	return slices.DeleteFunc(keys, func(k string) bool {
		return (f.hide != "" && strings.HasSuffix(k, "/"+f.hide)) || (f.hidden != nil && f.hidden(k))
	}), err
}

func (f *faultStore) CompareAndSwap(ctx context.Context, key string, expected, next []byte) (bool, error) {
	if err := f.check(opCAS, key); err != nil {
		return false, err
	}
	return f.Store.CompareAndSwap(ctx, key, expected, next)
}

func (f *faultStore) PutAllIfAllUnchanged(ctx context.Context, guards []kvstore.Guard, writes []kvstore.KV) (bool, error) {
	if len(writes) == 1 && strings.HasPrefix(writes[0].Key, credentials.MetaKeyPrefix) {
		if err := f.check(opPutAllMeta, writes[0].Key); err != nil {
			return false, err
		}
	}
	for _, w := range writes {
		if err := f.check(opPutAll, w.Key); err != nil {
			return false, err
		}
	}
	return f.Store.PutAllIfAllUnchanged(ctx, guards, writes)
}

// failOn fails op on every key that starts with prefix.
func failOn(op, prefix string) func(string, string) error {
	return func(o, key string) error {
		if o == op && strings.HasPrefix(key, prefix) {
			return errFault
		}
		return nil
	}
}

// failFrom fails op on key from its from'th call on.
func failFrom(op, key string, from int) func(string, string) error {
	var mu sync.Mutex
	calls := 0
	return func(o, k string) error {
		if o != op || k != key {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		calls++
		if calls >= from {
			return errFault
		}
		return nil
	}
}

// hideFrom hides every key ending in "/"+name from its from'th listing on.
func hideFrom(name string, from int) func(string) bool {
	var mu sync.Mutex
	n := 0
	return func(key string) bool {
		if !strings.HasSuffix(key, "/"+name) {
			return false
		}
		mu.Lock()
		defer mu.Unlock()
		n++
		return n >= from
	}
}

// faultyLocal is a local-backend target whose two services share one
// store that misbehaves as fs says.
// warmSealedStore gives st its data key and value-format record through a
// service with no fault, so a fault aimed at a credential operation meets
// that operation, not the store's one-time sealing setup.
func warmSealedStore(t *testing.T, tenant string, st credentials.Store) {
	t.Helper()
	ctx := context.Background()
	svc, err := credentials.NewCredentialService(&credentials.Config{Strategy: credentials.StrategyBarrier}, st,
		slog.New(slog.DiscardHandler), credentials.WithTenant(tenant))
	if err != nil {
		t.Fatalf("new credential service: %v", err)
	}
	if err := svc.StoreCredential(ctx, "credtest-warmup", []byte("w")); err != nil {
		t.Fatalf("warm store: %v", err)
	}
	if err := svc.DeleteCredential(ctx, "credtest-warmup"); err != nil {
		t.Fatalf("warm delete: %v", err)
	}
}

func faultyLocal(fs faultStore) credtest.Target {
	return credtest.Target{
		Backend: localDescriptor,
		Open: func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
			shared := fs
			shared.Store = newMemoryStore(t)
			warmSealedStore(t, tenant, shared.Store)
			return openNodes(t, tenant, credentials.Config{Strategy: credentials.StrategyBarrier},
				func() credentials.Store { return &shared }, source)
		},
	}
}

// localServices is a local-backend target declaring backend, whose Open
// returns the first n of two services; shared puts both over one store,
// otherwise each has its own.
func localServices(backend credentials.BackendDescriptor, n int, shared bool) credtest.Target {
	return credtest.Target{
		Backend: backend,
		Open: func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
			one := newMemoryStore(t)
			store := func() credentials.Store {
				if shared {
					return one
				}
				return newMemoryStore(t)
			}
			return openNodes(t, tenant, credentials.Config{Strategy: credentials.StrategyBarrier}, store, source)[:n]
		},
	}
}

// seededRemote is a provider-envelope remote target whose deployment, as
// each tenant's services open on it, already holds a record under each of
// names: a backend that does not start empty.
func seededRemote(names ...string) credtest.Target {
	target := remoteTarget(remoteDescriptor)
	open := target.Open
	target.Open = func(t *testing.T, tenant string, source credentials.RotationValueSource) []*credentials.CredentialService {
		nodes := open(t, tenant, source)
		for _, name := range names {
			if err := nodes[0].StoreCredential(context.Background(), name, []byte("stale")); err != nil {
				t.Fatalf("seed %q: %v", name, err)
			}
		}
		return nodes
	}
	return target
}

// renamedName is the backend name renamedRemote declares, while its
// services run on the provider-envelope remote and report its name.
const renamedName = "credtest-remote-renamed"

// renamedRemote is a provider-envelope remote target that declares a
// backend name other than the one its services report.
var renamedRemote = func() credtest.Target {
	target := remoteTarget(remoteDescriptor)
	target.Backend.Name = renamedName
	return target
}()

// runSuite runs the suite on target in a test run of its own and returns
// whether that run passed and what it printed.
func runSuite(t *testing.T, target credtest.Target) (bool, string) {
	t.Helper()
	out, err := os.CreateTemp(t.TempDir(), "run")
	if err != nil {
		t.Fatalf("temp file: %v", err)
	}
	stdout := os.Stdout
	os.Stdout = out
	ok := testing.RunTests(func(string, string) (bool, error) { return true, nil },
		[]testing.InternalTest{{Name: "Conformance", F: func(t *testing.T) { credtest.Run(t, target) }}})
	os.Stdout = stdout
	if err := out.Close(); err != nil {
		t.Fatalf("close output: %v", err)
	}
	output, err := os.ReadFile(out.Name())
	if err != nil {
		t.Fatalf("read output: %v", err)
	}
	return ok, string(output)
}

// TestRun_FailsBrokenBackends: the suite fails every backend that breaks
// its contract, and its output names each defect.
func TestRun_FailsBrokenBackends(t *testing.T) {
	wrongCustody := localDescriptor
	wrongCustody.Custody = credentials.CustodyProviderEnvelope
	badClass := localDescriptor
	badClass.Custody = "vault-only"
	plaintextLocal := localDescriptor
	plaintextLocal.Custody = credentials.CustodyProviderPlaintext
	platformNotEnvelope := fmt.Sprintf("custody %q, want %q", credentials.CustodyPlatform, credentials.CustodyProviderEnvelope)

	cases := []struct {
		name   string
		target credtest.Target
		want   []string
	}{
		{
			name:   "no Open",
			target: credtest.Target{Backend: localDescriptor},
			want:   []string{"credtest: Target.Open is nil"},
		},
		{
			name:   "one service",
			target: localServices(localDescriptor, 1, true),
			want:   []string{"credtest: Open returned 1 services for tenant credtest-tenant-a, want at least 2"},
		},
		{
			name:   "declared custody class unknown",
			target: localServices(badClass, 2, true),
			want:   []string{`declared custody class "vault-only" is not one of the three`},
		},
		{
			name:   "versions written with another custody class than declared",
			target: localServices(wrongCustody, 2, true),
			want: []string{
				"node 0 reports backend",
				`read "credtest-versions" reports backend`,
				`read "credtest-versions" version 0 ` + platformNotEnvelope,
				"node 0 version 1 " + platformNotEnvelope,
				": version 3 " + platformNotEnvelope,
			},
		},
		{
			name:   "nodes do not share records",
			target: localServices(localDescriptor, 2, false),
			want: []string{
				`read "credtest-versions" version 0: `,
				"node 0 read of the current version after delete: <nil>, want ErrCredentialNotFound",
				"node 0 read of version 1 after delete: <nil>, want ErrCredentialNotFound or ErrVersionNotFound",
				`node 0 still lists "credtest-delete"`,
				"read policy on a peer: ",
			},
		},
		{
			name:   "store refuses writes",
			target: faultyLocal(faultStore{fail: failOn(opPutAll, "")}),
			want: []string{
				`store "credtest-versions": `,
				`store "credtest-nograce": `,
				`store "credtest-delete": `,
				`store "credtest-due": `,
			},
		},
		{
			// A rotation's batch writes or deletes the value staged for
			// its version, from version 2 on; a first store's batch
			// deletes the one staged for version 1, and goes through.
			name: "rotation cannot stage",
			target: faultyLocal(faultStore{fail: func(op, key string) error {
				if op == opPutAll && strings.HasPrefix(key, credentials.StagedKeyPrefix) && !strings.HasSuffix(key, "/1") {
					return errFault
				}
				return nil
			}}),
			want: []string{
				": rotate: ",
				"--- FAIL: Conformance/versions",
				"--- FAIL: Conformance/rotation_without_grace",
				"--- FAIL: Conformance/delete_removes_every_version",
			},
		},
		{
			name:   "rotation claim never lands",
			target: faultyLocal(faultStore{fail: failOn(opCAS, "")}),
			want: []string{
				"RotateDue: ",
				"0 nodes rotated the due credential, want exactly 1",
				"the rotation value was drawn 0 times, want once",
				`read "credtest-due" version 0 = 2 bytes not equal to the stored value, want "credtest-due-rotated"`,
				`read "credtest-due" version 0 reports version 1, want 2`,
				"second RotateDue: ",
			},
		},
		{
			name:   "listing fails",
			target: faultyLocal(faultStore{fail: failOn(opList, "")}),
			want:   []string{": list: ", ": delete: "},
		},
		{
			name: "listing credential names fails",
			target: faultyLocal(faultStore{fail: func(op, prefix string) error {
				if op == opList && !strings.HasPrefix(prefix, credentials.StagedKeyPrefix) {
					return errFault
				}
				return nil
			}}),
			want: []string{"node 0 list: "},
		},
		{
			name:   "listing leaves a credential out",
			target: faultyLocal(faultStore{hide: "credtest-versions"}),
			want:   []string{`does not name "credtest-versions"`},
		},
		{
			name:   "old versions unreadable",
			target: faultyLocal(faultStore{fail: failOn(opGet, credentials.VersionKeyPrefix)}),
			want:   []string{`read "credtest-versions" version 1: `},
		},
		{
			name:   "policy cannot be written",
			target: faultyLocal(faultStore{fail: failOn(opPutAllMeta, credentials.MetaKeyPrefix+"credtest-due")}),
			want:   []string{"set policy: "},
		},
		{
			name:   "plaintext custody declared but release-on-evidence accepted",
			target: localServices(plaintextLocal, 2, true),
			want:   []string{"of a release-on-evidence policy: <nil>, want *ReleaseOnEvidenceCustodyError"},
		},
		{
			name:   "release policy cannot be written",
			target: faultyLocal(faultStore{fail: failOn(opPutAllMeta, credentials.MetaKeyPrefix+"credtest-release-add")}),
			want:   []string{"release-on-evidence policy on a platform backend: create <nil>, add "},
		},
		{
			name:   "tenants share one store",
			target: remoteTarget(sharedDescriptor),
			want:   []string{"node 0 of another tenant reads the credential: <nil>, want ErrCredentialNotFound"},
		},
		{
			name:   "metadata unreadable after rotation",
			target: faultyLocal(faultStore{fail: failFrom(opGet, credentials.MetaKeyPrefix+"credtest-nograce", 6)}),
			want:   []string{": list versions: "},
		},
		{
			// The third listing that would name credtest-due is the second
			// due pass's: it finds nothing to rotate.
			name:   "second scheduled rotation never runs",
			target: faultyLocal(faultStore{hidden: hideFrom("credtest-due", 3)}),
			want: []string{
				"the second due pass rotated 0 credentials, want 1",
				"the rotation value was drawn 1 times after two passes, want twice",
				`read "credtest-due" version 0 reports version 2, want 3`,
				"version 1 is still readable after the trim",
				"version 2 IsCurrent = true, want it current only at 3",
				"want 3 and 2, not 1",
			},
		},
		{
			// A deployment that already holds records under the suite's
			// names: every store raises the version past the one the suite
			// expects, and a refused create or move leaves a readable
			// record behind.
			name:   "deployment holds records the suite did not write",
			target: seededRemote("credtest-versions", "credtest-nograce", "credtest-release-create", "credtest-release-move"),
			want: []string{
				`read "credtest-versions" version 0 reports version 2, want 1`,
				"rotate reported 2 -> 3, want 1 -> 2",
				"versions after a rotation with no grace: ",
				"node 0 read of the refused create: <nil>, want ErrCredentialNotFound",
				"node 0 read after the refused move: <nil>, want ErrCredentialNotFound",
			},
		},
		{
			name:   "release-on-evidence refusals name another backend than declared",
			target: renamedRemote,
			want: []string{
				fmt.Sprintf("create refusal names backend %q custody %q, want %q %q", remoteName, credentials.CustodyProviderEnvelope, renamedName, credentials.CustodyProviderEnvelope),
				fmt.Sprintf("add refusal names backend %q custody %q, want %q %q", remoteName, credentials.CustodyProviderEnvelope, renamedName, credentials.CustodyProviderEnvelope),
				fmt.Sprintf("move refusal names backend %q custody %q, want %q %q", remoteName, credentials.CustodyProviderEnvelope, renamedName, credentials.CustodyProviderEnvelope),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ok, out := runSuite(t, tc.target)
			if ok {
				t.Fatalf("the suite passed a broken backend; it printed:\n%s", out)
			}
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Errorf("the suite's output does not report %q; it printed:\n%s", w, out)
				}
			}
		})
	}
}
