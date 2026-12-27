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
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	objcommon "github.com/jeremyhahn/go-objstore/pkg/common"
	objmemory "github.com/jeremyhahn/go-objstore/pkg/memory"

	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/objstore/objstoretest"
)

const testSecret = "s3cr3t-credential-content"

func localBackend(name, root string) Backend {
	return Backend{Name: name, Provider: "local", Settings: map[string]string{"path": root}}
}

func mustSet(t *testing.T, backends ...Backend) *Set {
	t.Helper()
	s, err := NewSet(backends)
	if err != nil {
		t.Fatalf("NewSet: %v", err)
	}
	t.Cleanup(func() {
		if err := s.closeStores(); err != nil {
			t.Errorf("closeStores: %v", err)
		}
	})
	return s
}

func mustFor(t *testing.T, s *Set, tenantID, name string) objstore.Store {
	t.Helper()
	store, err := s.For(tenantID, name)
	if err != nil {
		t.Fatalf("For(%q, %q): %v", tenantID, name, err)
	}
	return store
}

func credentialFiles(t *testing.T) objstore.CredentialFiles {
	t.Helper()
	dir := t.TempDir()
	files := objstore.CredentialFiles{KeyFile: filepath.Join(dir, "key"), SecretFile: filepath.Join(dir, "secret")}
	for path, content := range map[string]string{files.KeyFile: "key-id", files.SecretFile: testSecret} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return files
}

// requireAbsent fails if a check or an open made the directory root.
func requireAbsent(t *testing.T, root string) {
	t.Helper()
	if _, err := os.Stat(root); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the refused set made %s (stat: %v)", root, err)
	}
}

// faultyStore is a memory store whose listing and Close fail on request.
type faultyStore struct {
	objcommon.Storage
	listErr  error
	closeErr error
	closed   int
}

func (f *faultyStore) ListWithOptions(ctx context.Context, opts *objcommon.ListOptions) (*objcommon.ListResult, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.Storage.ListWithOptions(ctx, opts)
}

func (f *faultyStore) Close() error {
	f.closed++
	return f.closeErr
}

// registerProvider adds a provider under a name of the test's own, which
// reads both credential references.
func registerProvider(t *testing.T, open func(creds objcommon.Credentials) (objcommon.Storage, error)) string {
	t.Helper()
	// The registry outlives the test, so a repeated run needs a new name.
	name := t.Name() + "-" + filepath.Base(filepath.Dir(t.TempDir()))
	err := objstore.RegisterProvider(name, objstore.ProviderCredentials{Key: true, Secret: true},
		func(_ map[string]string, creds objcommon.Credentials) (objcommon.Storage, error) { return open(creds) })
	if err != nil {
		t.Fatalf("RegisterProvider: %v", err)
	}
	return name
}

func TestSetOpensEachBackendOnce(t *testing.T) {
	provider := objstoretest.NewProvider(t)
	root := filepath.Join(t.TempDir(), "objects")
	s := mustSet(t, Backend{Name: "a", Provider: provider.Name(), Tier: "hot"}, localBackend("b", root))

	first := mustFor(t, s, "acme", "a")
	if again := mustFor(t, s, "globex", "a"); again != first {
		t.Fatal("two calls got two stores for one backend")
	}
	if n := len(provider.Deliveries()); n != 1 {
		t.Fatalf("the backend was opened %d times, want 1", n)
	}

	local := mustFor(t, s, "acme", "b")
	if err := local.PutWithContext(t.Context(), "k", strings.NewReader("v")); err != nil {
		t.Fatal(err)
	}
	r, err := mustFor(t, s, "acme", "b").GetWithContext(t.Context(), "k")
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if got, err := io.ReadAll(r); err != nil || string(got) != "v" {
		t.Fatalf("read back %q, %v", got, err)
	}
	if ok, err := first.Exists(t.Context(), "k"); err != nil || ok {
		t.Fatalf("the object of one backend is on the other: %v, %v", ok, err)
	}
}

func TestSetUnknownBackendTyped(t *testing.T) {
	s := mustSet(t, Backend{Name: "a", Provider: "memory"})
	for _, name := range []string{"", "A", "missing"} {
		store, err := s.For("acme", name)
		var unknown *UnknownBackendError
		if !errors.As(err, &unknown) || unknown.Backend != name || store != nil {
			t.Fatalf("For(%q) = %v, %v; want *UnknownBackendError", name, store, err)
		}
		if !strings.Contains(err.Error(), `"`+name+`"`) {
			t.Fatalf("the error does not name the backend: %v", err)
		}
	}
}

func TestSetDuplicateNameRefused(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")

	_, err := NewSet([]Backend{localBackend("a", root), {Name: "a", Provider: "memory", Tenant: "acme"}})
	var dup *duplicateBackendError
	if !errors.As(err, &dup) || dup.Name != "a" {
		t.Fatalf("NewSet = %v, want *duplicateBackendError", err)
	}
	if !strings.Contains(err.Error(), `"a"`) {
		t.Fatalf("the error does not name the backend: %v", err)
	}
	requireAbsent(t, root)

	if _, err := NewSet([]Backend{localBackend("a", root), {Provider: "memory"}}); !errors.Is(err, errBackendUnnamed) {
		t.Fatalf("NewSet with an unnamed backend = %v", err)
	}
	requireAbsent(t, root)
}

func TestSetTenantBackendRefusesOtherTenant(t *testing.T) {
	s := mustSet(t,
		Backend{Name: "shared", Provider: "memory"},
		Backend{Name: "own", Provider: "memory", Tenant: "acme"})

	mustFor(t, s, "acme", "own")
	mustFor(t, s, "acme", "shared")
	mustFor(t, s, "globex", "shared")

	for _, tenantID := range []string{"globex", "ACME", "acme ", ""} {
		store, err := s.For(tenantID, "own")
		var owner *BackendOwnerError
		if !errors.As(err, &owner) || owner.Backend != "own" || owner.Tenant != tenantID || store != nil {
			t.Fatalf("For(%q, own) = %v, %v; want *BackendOwnerError", tenantID, store, err)
		}
	}
	if _, err := s.For("globex", "own"); strings.Contains(err.Error(), "acme") {
		t.Fatalf("the refusal tells whose the backend is: %v", err)
	}
}

func TestSetArchiveTierProviderRefused(t *testing.T) {
	for _, provider := range []string{"glacier", "azurearchive"} {
		root := filepath.Join(t.TempDir(), "objects")
		_, err := NewSet([]Backend{localBackend("a", root), {Name: "cold", Provider: provider, Tier: "archive"}})
		var archive *objstore.ArchiveTierUnsupportedError
		if !errors.As(err, &archive) || archive.Provider != provider {
			t.Fatalf("NewSet with %s = %v, want *ArchiveTierUnsupportedError", provider, err)
		}
		if !strings.Contains(err.Error(), `"cold"`) {
			t.Fatalf("the error does not name the backend: %v", err)
		}
		requireAbsent(t, root)
	}
}

func TestSetCredentialFilesReachProvider(t *testing.T) {
	provider := objstoretest.NewProvider(t)
	files := credentialFiles(t)
	mustSet(t, Backend{Name: "a", Provider: provider.Name(), Credentials: files})

	got := provider.Deliveries()
	if len(got) != 1 || got[0].Key != "key-id" {
		t.Fatalf("the provider got %d credentials, want the one the files hold", len(got))
	}
	if same, err := got[0].Secret.EqualBytes([]byte(testSecret)); err != nil || !same {
		t.Fatalf("the provider got another secret than the file holds (compare error: %v)", err)
	}

	t.Run("a provider that reads none refuses it", func(t *testing.T) {
		_, err := NewSet([]Backend{{Name: "a", Provider: "memory", Credentials: files}})
		var ignored *objstore.CredentialIgnoredError
		if !errors.As(err, &ignored) {
			t.Fatalf("NewSet = %v, want *CredentialIgnoredError", err)
		}
	})

	t.Run("a credential in the settings is refused", func(t *testing.T) {
		_, err := NewSet([]Backend{{Name: "a", Provider: provider.Name(), Settings: map[string]string{"secretKey": testSecret}}})
		var setting *objstore.CredentialSettingError
		if !errors.As(err, &setting) {
			t.Fatalf("NewSet = %v, want *CredentialSettingError", err)
		}
		if strings.Contains(err.Error(), testSecret) {
			t.Fatal("the error holds the credential")
		}
	})

	t.Run("a missing file is named", func(t *testing.T) {
		missing := objstore.CredentialFiles{KeyFile: files.KeyFile, SecretFile: files.SecretFile + "-missing"}
		_, err := NewSet([]Backend{{Name: "a", Provider: provider.Name(), Credentials: missing}})
		var file *objstore.CredentialFileError
		if !errors.As(err, &file) || file.File != missing.SecretFile || !strings.Contains(err.Error(), missing.SecretFile) {
			t.Fatalf("NewSet = %v, want *CredentialFileError for %s", err, missing.SecretFile)
		}
	})

	t.Run("a provider that quotes it does not leak it", func(t *testing.T) {
		quoting := registerProvider(t, func(creds objcommon.Credentials) (objcommon.Storage, error) {
			var err error
			if openErr := creds.Open(func(_, secret []byte) error {
				err = errors.Join(objcommon.ErrPermissionDenied, errors.New("bad secret "+string(secret)))
				return nil
			}); openErr != nil {
				return nil, openErr
			}
			return nil, err
		})
		_, err := NewSet([]Backend{{Name: "a", Provider: quoting, Credentials: files}})
		if !errors.Is(err, objcommon.ErrPermissionDenied) {
			t.Fatal("the kind of failure is lost")
		}
		requireNoSecret(t, err)
	})
}

// requireNoSecret walks everything err unwraps to and fails if a text in it
// holds the credential.
func requireNoSecret(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		return
	}
	if strings.Contains(err.Error(), testSecret) {
		t.Fatalf("a %T holds the credential", err)
	}
	switch u := err.(type) {
	case interface{ Unwrap() error }:
		requireNoSecret(t, u.Unwrap())
	case interface{ Unwrap() []error }:
		for _, e := range u.Unwrap() {
			requireNoSecret(t, e)
		}
	}
}

func TestSetFailedOpenClosesEarlierBackends(t *testing.T) {
	errClose := errors.New("close failed")
	opened := &faultyStore{Storage: objmemory.New(), closeErr: errClose}
	provider := registerProvider(t, func(objcommon.Credentials) (objcommon.Storage, error) { return opened, nil })
	// A file where the root should be: the check passes, the open does not.
	blocked := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocked, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	_, err := NewSet([]Backend{
		{Name: "a", Provider: provider},
		localBackend("b", filepath.Join(t.TempDir(), "objects")),
		localBackend("c", blocked),
	})
	var failed *backendError
	if !errors.As(err, &failed) || failed.Name != "c" {
		t.Fatalf("NewSet = %v, want the error of backend c first", err)
	}
	if opened.closed != 1 {
		t.Fatalf("the backend opened before was closed %d times, want 1", opened.closed)
	}
	if !errors.Is(err, errClose) {
		t.Fatalf("the failed close is not reported: %v", err)
	}
}

func TestSetHealthReportsUnreachable(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")
	kept := filepath.Join(t.TempDir(), "kept")
	remote := &faultyStore{
		Storage: objmemory.New(),
		listErr: errors.Join(objcommon.ErrBucketNotFound, errors.New("request signed with "+testSecret)),
	}
	provider := registerProvider(t, func(objcommon.Credentials) (objcommon.Storage, error) { return remote, nil })
	s := mustSet(t, localBackend("gone", root), localBackend("kept", kept),
		Backend{Name: "memory", Provider: "memory"}, Backend{Name: "remote", Provider: provider})
	if err := mustFor(t, s, "acme", "kept").PutWithContext(t.Context(), "t/acme/k", strings.NewReader("v")); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}

	before := time.Now()
	report := s.Health(t.Context())
	if len(report) != 4 {
		t.Fatalf("Health reports %d backends, want 4", len(report))
	}
	for name, h := range report {
		if h.Checked.Before(before.Truncate(0)) || h.Checked.After(time.Now()) {
			t.Errorf("%s: checked at %v", name, h.Checked)
		}
		if h.Reachable != (h.LastError == nil) {
			t.Errorf("%s: reachable %v with error %v", name, h.Reachable, h.LastError)
		}
		requireNoSecret(t, h.LastError)
	}
	for name, want := range map[string]error{"gone": fs.ErrNotExist, "remote": objcommon.ErrBucketNotFound} {
		var failed *backendError
		if err := report[name].LastError; !errors.Is(err, want) || !errors.As(err, &failed) || failed.Name != name {
			t.Errorf("%s: error %v, want %v", name, err, want)
		}
	}
	for _, name := range []string{"kept", "memory"} {
		if !report[name].Reachable {
			t.Errorf("%s: %v", name, report[name].LastError)
		}
	}
	requireAbsent(t, root)

	// It is asked again each time: the backend that is back is reachable.
	remote.listErr = nil
	if h := s.Health(t.Context())["remote"]; !h.Reachable {
		t.Errorf("remote is back and not reachable: %v", h.LastError)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	for name, h := range s.Health(ctx) {
		if h.Reachable || !errors.Is(h.LastError, context.Canceled) {
			t.Errorf("%s: a canceled check says reachable %v, %v", name, h.Reachable, h.LastError)
		}
	}
}

func TestSetHealthRootIsAFile(t *testing.T) {
	root := filepath.Join(t.TempDir(), "objects")
	s := mustSet(t, localBackend("a", root))
	if err := os.Remove(root); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(root, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if h := s.Health(t.Context())["a"]; h.Reachable || h.LastError == nil {
		t.Fatalf("a root that is a file is reported reachable: %+v", h)
	}
}

func TestProviderErrorTellsTheKind(t *testing.T) {
	seen := make(map[string]error)
	for _, cause := range []error{
		objcommon.ErrBucketNotFound, objcommon.ErrPermissionDenied, objcommon.ErrUnauthenticated,
		objcommon.ErrInvalidArgument, objcommon.ErrResourceExhausted, context.Canceled,
		context.DeadlineExceeded, errors.New("anything else"),
	} {
		err := &providerError{cause: cause}
		if other, dup := seen[err.Error()]; dup {
			t.Errorf("%v and %v have one text, %q", cause, other, err)
		}
		seen[err.Error()] = cause
		if !errors.Is(err, cause) {
			t.Errorf("%q does not match its cause %v", err, cause)
		}
	}
}
