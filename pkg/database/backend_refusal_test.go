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

package database

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
)

// backendOps drives every data operation of a Backend and returns the error
// each one gave, keyed by the operation's name.
func backendOps(b Backend) map[string]error {
	ctx := context.Background()
	out := map[string]error{}
	_, out["Get"] = b.Get(ctx, []byte("k"))
	out["Put"] = b.Put(ctx, []byte("k"), []byte("v"))
	out["Delete"] = b.Delete(ctx, []byte("k"))
	out["DeleteRange"] = b.DeleteRange(ctx, []byte("a"), []byte("z"))
	_, out["List"] = b.List(ctx, "")
	_, out["Range"] = b.Range(ctx, []byte("a"), []byte("z"), 10)
	out["Batch"] = b.Batch(ctx, []BatchOp{{Key: []byte("k"), Value: []byte("v")}})
	return out
}

// TestDropRemnant_RefusesEveryOperation: the stand-in for a fenced database
// whose store no longer opens serves nothing: every operation is refused with
// the database's DroppingError, and it reports the root and external
// directories the retried drop removes.
func TestDropRemnant_RefusesEveryOperation(t *testing.T) {
	r := &dropRemnant{name: "orders", tenantID: "acme", root: "/data/orders", external: []string{"/wal/orders"}}
	for op, err := range backendOps(r) {
		var de *DroppingError
		if !errors.As(err, &de) {
			t.Fatalf("%s = %v, want *DroppingError", op, err)
		}
		if de.Name != "orders" || de.TenantID != "acme" {
			t.Fatalf("%s refused for %q/%q, want acme/orders", op, de.TenantID, de.Name)
		}
	}
	if err := r.Close(); err != nil {
		t.Fatalf("Close = %v, want nil: a remnant holds nothing open", err)
	}
	if got := r.DataRoot(); got != "/data/orders" {
		t.Fatalf("DataRoot = %q, want /data/orders", got)
	}
	if got := r.ExternalDirs(); len(got) != 1 || got[0] != "/wal/orders" {
		t.Fatalf("ExternalDirs = %v, want [/wal/orders]", got)
	}
}

// TestUnopenedBackend_RefusesEveryOperation: a database registered without a
// store refuses every operation with the refusal it was registered with, or
// with *NotOpenError when it has none.
func TestUnopenedBackend_RefusesEveryOperation(t *testing.T) {
	refusal := errors.New("backend not served on this node")
	for op, err := range backendOps(unopenedBackend{name: "orders", refusal: refusal}) {
		if !errors.Is(err, refusal) {
			t.Fatalf("%s = %v, want the registered refusal", op, err)
		}
	}
	for op, err := range backendOps(unopenedBackend{name: "orders"}) {
		var ne *NotOpenError
		if !errors.As(err, &ne) || ne.Name != "orders" {
			t.Fatalf("%s = %v, want *NotOpenError for orders", op, err)
		}
	}
	if err := (unopenedBackend{name: "orders"}).Close(); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}
}

// failingBindingFactory resolves a root but fails to resolve the binding.
type failingBindingFactory struct {
	rootedFactory
	err error
}

func (f *failingBindingFactory) RecordBinding(DatabaseConfig) (*Binding, error) { return nil, f.err }

// TestNewDropRemnant_UnresolvableRecordRefused: a remnant is never built with
// a root or binding the factory could not resolve: the drop's reopen fails
// with both the store's open error and the resolver's, so nothing is removed
// on a guess.
func TestNewDropRemnant_UnresolvableRecordRefused(t *testing.T) {
	openErr := errors.New("store does not open")
	rootErr := errors.New("root unresolvable")
	cfg := DatabaseConfig{Name: "orders", TenantID: "acme"}

	m := &Manager{factory: &rootedFactory{node: t.TempDir(), fail: map[string]error{"orders": rootErr}}}
	b, err := m.newDropRemnant(cfg, openErr)
	if b != nil || !errors.Is(err, openErr) || !errors.Is(err, rootErr) {
		t.Fatalf("newDropRemnant with an unresolvable root = %v, %v; want nil and both errors", b, err)
	}

	bindErr := errors.New("binding unresolvable")
	m = &Manager{factory: &failingBindingFactory{rootedFactory: rootedFactory{node: t.TempDir()}, err: bindErr}}
	b, err = m.newDropRemnant(cfg, openErr)
	if b != nil || !errors.Is(err, openErr) || !errors.Is(err, bindErr) {
		t.Fatalf("newDropRemnant with an unresolvable binding = %v, %v; want nil and both errors", b, err)
	}
}

// TestRefusalErrors_NameTheirSubject: each refusal's message names what it
// refused, and a wrapped cause stays reachable.
func TestRefusalErrors_NameTheirSubject(t *testing.T) {
	cause := errors.New("permission denied")
	cases := []struct {
		err  error
		want []string
	}{
		{&StoreRootSwappedError{Root: "/data/orders", Replaced: true}, []string{`"/data/orders"`, "not the directory the create recorded"}},
		{&StoreRootSwappedError{Root: "/data/orders", Mode: os.ModeSymlink}, []string{`"/data/orders"`, "no longer a directory", "L"}},
		{&StoreInspectError{Path: "/data/orders", Err: cause}, []string{`"/data/orders"`, "permission denied"}},
		{&CreatesFencedError{Name: "orders"}, []string{`"orders"`, "encryption migration"}},
		{&ObjstoreOpenerRequiredError{Name: "blobs"}, []string{`"blobs"`, "objstore"}},
		{&ObjectStorageNotReclaimableError{Name: "blobs", Store: "*s3.Store"}, []string{`"blobs"`, "*s3.Store", "storage.Reclaimer"}},
	}
	for _, c := range cases {
		msg := c.err.Error()
		for _, w := range c.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%T.Error() = %q, want it to contain %q", c.err, msg, w)
			}
		}
	}
	if !errors.Is(&StoreInspectError{Path: "/p", Err: cause}, cause) {
		t.Error("StoreInspectError does not unwrap to its cause")
	}
	if !errors.Is(&InvalidCatalogRecordError{Name: "orders", Err: cause}, cause) {
		t.Error("InvalidCatalogRecordError does not unwrap to its cause")
	}
}
