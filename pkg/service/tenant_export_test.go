package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// memTenantSource is an in-memory TenantDatabaseSource.
type memTenantSource struct {
	dbs     map[string]map[string][]byte // tenant -> database -> snapshot
	listErr error
	snapErr error
}

func (m *memTenantSource) ListTenantDatabases(_ context.Context, tenantID string) ([]string, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	names := make([]string, 0, len(m.dbs[tenantID]))
	for name := range m.dbs[tenantID] {
		names = append(names, name)
	}
	return names, nil
}

func (m *memTenantSource) SnapshotTenantDatabase(_ context.Context, tenantID, database string) ([]byte, error) {
	if m.snapErr != nil {
		return nil, m.snapErr
	}
	return append([]byte(nil), m.dbs[tenantID][database]...), nil
}

// memTenantTarget is an in-memory TenantImportTarget that records every write.
type memTenantTarget struct {
	created   map[string]tenant.IsolationType
	names     map[string]string
	dbs       map[string]map[string][]byte
	writes    int
	createErr error
	// failOnRestore makes the n-th RestoreTenantDatabase call (1-based)
	// fail with restoreErr; 0 never fails.
	failOnRestore int
	restoreErr    error
	restores      int
	deleteErr     error
	deletes       int
}

func newMemTenantTarget() *memTenantTarget {
	return &memTenantTarget{
		created: map[string]tenant.IsolationType{},
		names:   map[string]string{},
		dbs:     map[string]map[string][]byte{},
	}
}

func (m *memTenantTarget) CreateImportedTenant(_ context.Context, tenantID, name string, iso tenant.IsolationType) error {
	m.writes++
	if m.createErr != nil {
		return m.createErr
	}
	m.created[tenantID] = iso
	m.names[tenantID] = name
	m.dbs[tenantID] = map[string][]byte{}
	return nil
}

func (m *memTenantTarget) RestoreTenantDatabase(_ context.Context, tenantID, database string, data []byte) error {
	m.writes++
	m.restores++
	if m.failOnRestore != 0 && m.restores == m.failOnRestore {
		return m.restoreErr
	}
	m.dbs[tenantID][database] = append([]byte(nil), data...)
	return nil
}

func (m *memTenantTarget) DeleteImportedTenant(_ context.Context, tenantID string) error {
	m.deletes++
	if m.deleteErr != nil {
		return m.deleteErr
	}
	delete(m.created, tenantID)
	delete(m.names, tenantID)
	delete(m.dbs, tenantID)
	return nil
}

func tenantExportFixture() *memTenantSource {
	return &memTenantSource{dbs: map[string]map[string][]byte{
		"acme": {
			"orders":  []byte("order-1,order-2,order-3"),
			"users":   []byte("alice;bob"),
			"metrics": bytes.Repeat([]byte{0xAB}, 64),
		},
		"other": {"secret": []byte("not acme's")},
	}}
}

func newTenantExportService(t *testing.T) *BackupService {
	t.Helper()
	return mustNewBackupService(t, nil).(*BackupService)
}

func exportAcme(t *testing.T, keyRef string) *TenantExportResult {
	t.Helper()
	res, err := newTenantExportService(t).ExportTenant(context.Background(), tenantExportFixture(), ExportTenantOptions{
		TenantID: "acme", TenantName: "Acme Corp", Isolation: tenant.IsolationPrefix, KeyRef: keyRef,
	})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	return res
}

func TestTenantExportImport_EqualContentOnEveryRung(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC1)
	res := exportAcme(t, keyRef)
	if want := []string{"metrics", "orders", "users"}; len(res.Databases) != 3 || res.Databases[0] != want[0] || res.Databases[2] != want[2] {
		t.Fatalf("exported databases = %v, want %v", res.Databases, want)
	}
	if bytes.Contains(res.Bundle, []byte("alice;bob")) || bytes.Contains(res.Bundle, []byte("order-1")) {
		t.Fatal("bundle carries database content in plaintext")
	}
	src := tenantExportFixture()
	for _, iso := range []tenant.IsolationType{tenant.IsolationPrefix, tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			dst := newMemTenantTarget()
			// A fresh service: the importing deployment shares only the KEK.
			got, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: iso})
			if err != nil {
				t.Fatalf("ImportTenant: %v", err)
			}
			if got.TenantID != "acme" || got.Isolation != iso || got.BundleID != res.BundleID || len(got.Databases) != 3 {
				t.Fatalf("result = %+v", got)
			}
			if dst.created["acme"] != iso || dst.names["acme"] != "Acme Corp" {
				t.Fatalf("tenant created as %q/%q, want %q/Acme Corp", dst.created["acme"], dst.names["acme"], iso)
			}
			if len(dst.dbs["acme"]) != len(src.dbs["acme"]) {
				t.Fatalf("imported %d databases, want %d", len(dst.dbs["acme"]), len(src.dbs["acme"]))
			}
			for name, want := range src.dbs["acme"] {
				if !bytes.Equal(dst.dbs["acme"][name], want) {
					t.Fatalf("database %s = %q, want %q", name, dst.dbs["acme"][name], want)
				}
			}
			if _, leaked := dst.dbs["other"]; leaked {
				t.Fatal("another tenant's database was imported")
			}
		})
	}
}

func TestTenantExportImport_EmptyTenantRoundTrips(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC2)
	res, err := newTenantExportService(t).ExportTenant(context.Background(), &memTenantSource{}, ExportTenantOptions{TenantID: "empty", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	dst := newMemTenantTarget()
	if _, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationRaft}); err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if dst.created["empty"] != tenant.IsolationRaft || len(dst.dbs["empty"]) != 0 {
		t.Fatalf("empty tenant import = %+v", dst)
	}
}

// isTenantBundleRefusal reports whether err is one of the typed refusals a
// damaged bundle can produce.
func isTenantBundleRefusal(err error) bool {
	var (
		malformed *TenantBundleMalformedError
		version   *TenantBundleVersionError
		tampered  *TenantBundleTamperedError
		unwrap    *BackupDecryptionFailedError
		lookup    *BackupKeyDirNotConfiguredError
	)
	return errors.As(err, &malformed) || errors.As(err, &version) || errors.As(err, &tampered) ||
		errors.As(err, &unwrap) || errors.As(err, &lookup)
}

func TestTenantImport_RefusesEveryFlippedByteAndWritesNothing(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC3)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)
	for i := range res.Bundle {
		bad := append([]byte(nil), res.Bundle...)
		bad[i] ^= 0x01
		dst := newMemTenantTarget()
		_, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: bad, Isolation: tenant.IsolationPrefix})
		if err == nil {
			t.Fatalf("byte %d flipped: import accepted", i)
		}
		if !isTenantBundleRefusal(err) {
			t.Fatalf("byte %d flipped: untyped refusal %T: %v", i, err, err)
		}
		if dst.writes != 0 {
			t.Fatalf("byte %d flipped: %d writes before the refusal", i, dst.writes)
		}
	}
}

func TestTenantImport_RefusesEveryTruncation(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC4)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)
	for n := 0; n < len(res.Bundle); n++ {
		dst := newMemTenantTarget()
		_, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle[:n], Isolation: tenant.IsolationPrefix})
		var malformed *TenantBundleMalformedError
		if !errors.As(err, &malformed) {
			t.Fatalf("truncated to %d bytes: err = %v, want *TenantBundleMalformedError", n, err)
		}
		if dst.writes != 0 {
			t.Fatalf("truncated to %d bytes: %d writes", n, dst.writes)
		}
	}
	extended := append(append([]byte(nil), res.Bundle...), 0)
	_, err := svc.ImportTenant(context.Background(), newMemTenantTarget(), ImportTenantOptions{Bundle: extended, Isolation: tenant.IsolationPrefix})
	var malformed *TenantBundleMalformedError
	if !errors.As(err, &malformed) {
		t.Fatalf("trailing byte: err = %v, want *TenantBundleMalformedError", err)
	}
}

// TestTenantImport_RefusesTamperedManifestSignatureAndDatabase flips one
// byte of the sealed manifest body, of its AEAD tag (the signature) and of
// a database payload, and swaps two databases' payloads: each is
// *TenantBundleTamperedError and writes nothing.
func TestTenantImport_RefusesTamperedManifestSignatureAndDatabase(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC5)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)
	cases := map[string]func(b *TenantBundle){
		"manifest":  func(b *TenantBundle) { b.SealedManifest[len(b.SealedManifest)/2] ^= 0x80 },
		"signature": func(b *TenantBundle) { b.SealedManifest[len(b.SealedManifest)-1] ^= 0x01 },
		"database":  func(b *TenantBundle) { b.Databases[1].Stored[20] ^= 0x01 },
		"swapped": func(b *TenantBundle) {
			b.Databases[0].Stored, b.Databases[1].Stored = b.Databases[1].Stored, b.Databases[0].Stored
		},
		"renamed tenant": func(b *TenantBundle) { b.TenantID = "mallory" },
		"dropped database": func(b *TenantBundle) {
			b.Databases = b.Databases[:2]
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			b, err := DecodeTenantBundle(res.Bundle)
			if err != nil {
				t.Fatalf("DecodeTenantBundle: %v", err)
			}
			mutate(b)
			dst := newMemTenantTarget()
			_, err = svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: EncodeTenantBundle(b), Isolation: tenant.IsolationVolume})
			var tampered *TenantBundleTamperedError
			if !errors.As(err, &tampered) {
				t.Fatalf("err = %v, want *TenantBundleTamperedError", err)
			}
			if dst.writes != 0 {
				t.Fatalf("%d writes before the refusal", dst.writes)
			}
		})
	}
}

func TestTenantImport_RefusesUnknownFormatVersion(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC6)
	b, err := DecodeTenantBundle(exportAcme(t, keyRef).Bundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	b.FormatVersion = 99
	_, err = newTenantExportService(t).ImportTenant(context.Background(), newMemTenantTarget(), ImportTenantOptions{Bundle: EncodeTenantBundle(b), Isolation: tenant.IsolationPrefix})
	var version *TenantBundleVersionError
	if !errors.As(err, &version) || version.FormatVersion != 99 {
		t.Fatalf("err = %v, want *TenantBundleVersionError(99)", err)
	}
}

func TestTenantImport_KeyRefOverrideAndWrongKey(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC7)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)

	wrong := writeTestKeyFile(t, 0xC8)
	dst := newMemTenantTarget()
	_, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix, DecryptionKeyRef: wrong})
	var unwrap *BackupDecryptionFailedError
	if !errors.As(err, &unwrap) || dst.writes != 0 {
		t.Fatalf("wrong key: err = %v writes = %d, want *BackupDecryptionFailedError and no writes", err, dst.writes)
	}

	// The same KEK under another name on the importing deployment.
	kek, err := os.ReadFile(filepath.Join(sharedKeyDir, keyRef))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	renamed := "tenant-export-renamed.key"
	if err := os.WriteFile(filepath.Join(sharedKeyDir, renamed), kek, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if _, err := svc.ImportTenant(context.Background(), newMemTenantTarget(), ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix, DecryptionKeyRef: renamed}); err != nil {
		t.Fatalf("renamed key: %v", err)
	}
}

func TestTenantImport_RefusesUnknownIsolationRung(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC9)
	res := exportAcme(t, keyRef)
	for _, iso := range []tenant.IsolationType{"", "shared", "PREFIX"} {
		dst := newMemTenantTarget()
		_, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: iso})
		var rung *TenantImportIsolationError
		if !errors.As(err, &rung) || dst.writes != 0 {
			t.Fatalf("rung %q: err = %v writes = %d", iso, err, dst.writes)
		}
	}
}

func TestTenantExport_Refusals(t *testing.T) {
	svc := newTenantExportService(t)
	ctx := context.Background()
	var noTenant *TenantExportEmptyTenantError
	if _, err := svc.ExportTenant(ctx, tenantExportFixture(), ExportTenantOptions{KeyRef: "k"}); !errors.As(err, &noTenant) {
		t.Fatalf("no tenant: err = %v", err)
	}
	var noKey *TenantExportKeyRequiredError
	if _, err := svc.ExportTenant(ctx, tenantExportFixture(), ExportTenantOptions{TenantID: "acme"}); !errors.As(err, &noKey) {
		t.Fatalf("no key: err = %v", err)
	}
	keyRef := writeTestKeyFile(t, 0xCA)
	boom := errors.New("store unavailable")
	for name, src := range map[string]*memTenantSource{
		"list":     {listErr: boom},
		"snapshot": {dbs: tenantExportFixture().dbs, snapErr: boom},
	} {
		_, err := svc.ExportTenant(ctx, src, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
		var exportErr *TenantExportError
		if !errors.As(err, &exportErr) || !errors.Is(err, boom) {
			t.Fatalf("%s: err = %v, want *TenantExportError wrapping the store error", name, err)
		}
	}
}

func TestTenantImport_TargetFailureIsTyped(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCB)
	res := exportAcme(t, keyRef)
	boom := errors.New("tenant exists")
	dst := newMemTenantTarget()
	dst.createErr = boom
	_, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationBarrier})
	var importErr *TenantImportError
	if !errors.As(err, &importErr) || !errors.Is(err, boom) || importErr.TenantID != "acme" {
		t.Fatalf("err = %v, want *TenantImportError wrapping the target error", err)
	}
}

// TestTenantImport_FailedImportLeavesNothingBehind fails the target on the
// second database: afterwards neither the tenant nor the first database
// exists, and a retry of the same bundle succeeds.
func TestTenantImport_FailedImportLeavesNothingBehind(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCC)
	res := exportAcme(t, keyRef)
	svc := newTenantExportService(t)
	boom := errors.New("disk full")
	dst := newMemTenantTarget()
	dst.failOnRestore = 2
	dst.restoreErr = boom

	_, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationBarrier})
	var importErr *TenantImportError
	if !errors.As(err, &importErr) || !errors.Is(err, boom) || importErr.Database != res.Databases[1] {
		t.Fatalf("err = %v, want *TenantImportError for database %q wrapping the target error", err, res.Databases[1])
	}
	if dst.deletes != 1 {
		t.Fatalf("DeleteImportedTenant called %d times, want 1", dst.deletes)
	}
	if _, ok := dst.created["acme"]; ok {
		t.Fatal("tenant acme remains after the failed import")
	}
	if _, ok := dst.dbs["acme"]; ok {
		t.Fatalf("databases of acme remain after the failed import: %v", dst.dbs["acme"])
	}

	dst.failOnRestore = 0
	got, err := svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationBarrier})
	if err != nil {
		t.Fatalf("retry ImportTenant: %v", err)
	}
	if len(got.Databases) != len(res.Databases) {
		t.Fatalf("retry imported %v, want %v", got.Databases, res.Databases)
	}
	want := tenantExportFixture().dbs["acme"]
	for name, data := range want {
		if !bytes.Equal(dst.dbs["acme"][name], data) {
			t.Fatalf("database %q after retry = %q, want %q", name, dst.dbs["acme"][name], data)
		}
	}
}

// TestTenantImport_RollbackFailureIsReported keeps the rollback's own
// failure visible next to the failure that triggered it.
func TestTenantImport_RollbackFailureIsReported(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCD)
	res := exportAcme(t, keyRef)
	boom := errors.New("disk full")
	stuck := errors.New("tenant busy")
	dst := newMemTenantTarget()
	dst.failOnRestore = 1
	dst.restoreErr = boom
	dst.deleteErr = stuck

	_, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationRaft})
	var rbErr *TenantImportRollbackError
	if !errors.Is(err, boom) || !errors.As(err, &rbErr) || !errors.Is(err, stuck) || rbErr.TenantID != "acme" {
		t.Fatalf("err = %v, want the target error joined with *TenantImportRollbackError", err)
	}
}

// TestTenantImport_CancelledImportRollsBack cancels the context after the
// first database: the rollback still runs.
func TestTenantImport_CancelledImportRollsBack(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCE)
	res := exportAcme(t, keyRef)
	ctx, cancel := context.WithCancel(context.Background())
	dst := &cancellingTarget{memTenantTarget: newMemTenantTarget(), cancel: cancel}

	_, err := newTenantExportService(t).ImportTenant(ctx, dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if dst.deletes != 1 || len(dst.created) != 0 || len(dst.dbs) != 0 {
		t.Fatalf("after cancel: deletes=%d created=%v dbs=%d, want the import undone", dst.deletes, dst.created, len(dst.dbs))
	}
}

// cancellingTarget cancels the import's context after its first restore.
type cancellingTarget struct {
	*memTenantTarget
	cancel context.CancelFunc
}

func (c *cancellingTarget) RestoreTenantDatabase(ctx context.Context, tenantID, database string, data []byte) error {
	err := c.memTenantTarget.RestoreTenantDatabase(ctx, tenantID, database, data)
	c.cancel()
	return err
}
