// Copyright (c) 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package storage_test

import (
	"errors"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore/objstoretest"
	"github.com/jeremyhahn/go-qrdb/sdk/go/storage"
)

func writeSeamCredential(t *testing.T, name, value string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, []byte(value), 0o600); err != nil {
		t.Fatalf("write %s: %v", name, err)
	}
	return path
}

// TestObjStoreProviderSeam_ConsumerPath: a consumer, through SDK names only,
// lists the providers, finds its own, checks its configuration, opens it with
// credential files, writes and reads back, reads the provider name back from
// the engine and closes it.
func TestObjStoreProviderSeam_ConsumerPath(t *testing.T) {
	p := objstoretest.NewProvider(t)

	var found *storage.ObjStoreProviderInfo
	for _, info := range storage.ObjStoreProviders() {
		if info.Name == p.Name() {
			info := info
			found = &info
		}
	}
	if found == nil {
		t.Fatalf("ObjStoreProviders does not list %s", p.Name())
	}
	if !found.Registered || found.Credentials != (storage.ObjStoreProviderCredentials{Key: true, Secret: true}) {
		t.Fatalf("listed %+v, want a registration reading key and secret", *found)
	}

	files := storage.ObjStoreCredentialFiles{
		KeyFile:    writeSeamCredential(t, "key", "FAKESEAMKEY0000"),
		SecretFile: writeSeamCredential(t, "secret", "fake-seam-secret"),
	}
	opt := storage.WithObjStoreCredentialFiles(files)
	if err := storage.CheckObjStoreProvider(p.Name(), map[string]string{}, opt); err != nil {
		t.Fatalf("CheckObjStoreProvider: %v", err)
	}
	if len(p.Deliveries()) != 0 {
		t.Fatal("the check opened the provider")
	}

	engine, err := storage.NewObjStoreStorage(p.Name(), map[string]string{}, opt)
	if err != nil {
		t.Fatalf("NewObjStoreStorage: %v", err)
	}
	if got := p.Deliveries(); len(got) != 1 || got[0].Key != "FAKESEAMKEY0000" {
		t.Fatalf("deliveries = %+v, want one carrying the key file's contents", got)
	}
	var store storage.Storage = engine
	if err := store.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if v, err := store.Get([]byte("k")); err != nil || string(v) != "v" {
		t.Fatalf("Get = %q, %v; want v", v, err)
	}
	if got := engine.Provider(); got != p.Name() {
		t.Fatalf("Provider() = %q, want %q", got, p.Name())
	}
	if err := engine.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestObjStoreProviderSeam_RefusalsThroughSDK: errors.As reaches each typed
// refusal of CheckObjStoreProvider through its SDK name.
func TestObjStoreProviderSeam_RefusalsThroughSDK(t *testing.T) {
	secret := filepath.Join(t.TempDir(), "absent-secret")
	cases := []struct {
		name     string
		provider string
		settings map[string]string
		opts     []storage.ObjStoreOption
		is       func(error) bool
	}{
		{"archive", "glacier", nil, nil, func(err error) bool {
			var e *storage.ObjStoreArchiveTierUnsupportedError
			return errors.As(err, &e)
		}},
		{"unknown", "qrdb-no-such-provider", nil, nil, func(err error) bool {
			var e *storage.ObjStoreUnsupportedProviderError
			return errors.As(err, &e)
		}},
		{"ignored", "memory", nil, []storage.ObjStoreOption{
			storage.WithObjStoreCredentialFiles(storage.ObjStoreCredentialFiles{SecretFile: secret}),
		}, func(err error) bool {
			var e *storage.ObjStoreCredentialIgnoredError
			return errors.As(err, &e) && e.Credential == storage.ObjStoreCredentialSecret
		}},
		{"inline", "memory", map[string]string{"secret_key": "seam-inline-value"}, nil, func(err error) bool {
			var e *storage.ObjStoreCredentialSettingError
			return errors.As(err, &e)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := storage.CheckObjStoreProvider(tc.provider, tc.settings, tc.opts...)
			if !tc.is(err) {
				t.Fatalf("CheckObjStoreProvider(%q) = %v: typed refusal not reachable", tc.provider, err)
			}
			if strings.Contains(err.Error(), "seam-inline-value") {
				t.Fatalf("refusal carries a setting value: %v", err)
			}
		})
	}
}

// TestObjStoreProviderSeam_NoBackendImport: sdk/go/storage imports no
// go-objstore package; the consumer's seam names go-qrdb types only.
func TestObjStoreProviderSeam_NoBackendImport(t *testing.T) {
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	parsed := 0
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("parse %s: %v", path, err)
		}
		parsed++
		for _, imp := range f.Imports {
			ip, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				t.Fatalf("%s: import %s: %v", path, imp.Path.Value, err)
			}
			if strings.HasPrefix(ip, "github.com/jeremyhahn/go-objstore") {
				t.Errorf("%s imports %s", path, ip)
			}
		}
	}
	if parsed == 0 {
		t.Fatal("no non-test file parsed")
	}
}
