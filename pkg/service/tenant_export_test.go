package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	dropErr       error
	drops         int
	dropped       []string
}

func newMemTenantTarget() *memTenantTarget {
	return &memTenantTarget{
		created: map[string]tenant.IsolationType{},
		names:   map[string]string{},
		dbs:     map[string]map[string][]byte{},
	}
}

// CreateImportedTenant creates the tenant, runs restore before it is
// published and, like the tenant service's undo, removes the tenant again
// when restore fails.
func (m *memTenantTarget) CreateImportedTenant(ctx context.Context, tenantID, name string, iso tenant.IsolationType, _ *OnboardTenantRequest, restore func(context.Context) error) (*OnboardTenantResult, error) {
	m.writes++
	if m.createErr != nil {
		return nil, m.createErr
	}
	m.created[tenantID] = iso
	m.names[tenantID] = name
	m.dbs[tenantID] = map[string][]byte{}
	if err := restore(ctx); err != nil {
		delete(m.created, tenantID)
		delete(m.names, tenantID)
		delete(m.dbs, tenantID)
		return nil, err
	}
	return &OnboardTenantResult{}, nil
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

func (m *memTenantTarget) DropImportedDatabases(_ context.Context, tenantID string, databases []string) error {
	m.drops++
	m.dropped = append(m.dropped, databases...)
	if m.dropErr != nil {
		return m.dropErr
	}
	for _, name := range databases {
		delete(m.dbs[tenantID], name)
	}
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
	signer := testTenantBundleSigner(t)
	return mustNewBackupService(t, nil, WithTenantBundleSigning(signer, [][]byte{signer.PublicKey()})).(*BackupService)
}

var (
	testTenantSignerOnce sync.Once
	testTenantSigner     *TenantBundleSigner
	errTestTenantSigner  error
)

// testTenantBundleSigner is the signing key of the test deployment that
// exports and imports, generated once per test binary.
func testTenantBundleSigner(t *testing.T) *TenantBundleSigner {
	t.Helper()
	testTenantSignerOnce.Do(func() { testTenantSigner, errTestTenantSigner = GenerateTenantBundleSigner() })
	if errTestTenantSigner != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", errTestTenantSigner)
	}
	return testTenantSigner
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
		signature *TenantBundleSignatureError
		unwrap    *BackupDecryptionFailedError
		lookup    *BackupKeyDirNotConfiguredError
	)
	return errors.As(err, &malformed) || errors.As(err, &version) || errors.As(err, &tampered) ||
		errors.As(err, &signature) || errors.As(err, &unwrap) || errors.As(err, &lookup)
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
			_, err = svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: mustEncodeTenantBundle(t, b), Isolation: tenant.IsolationVolume})
			// A change to a signed field fails the signature first; a
			// change to a database payload fails its digest.
			var tampered *TenantBundleTamperedError
			var sigErr *TenantBundleSignatureError
			if !errors.As(err, &tampered) && (!errors.As(err, &sigErr) || sigErr.Reason != TenantBundleBadSignature) {
				t.Fatalf("err = %v, want *TenantBundleTamperedError or a bad-signature *TenantBundleSignatureError", err)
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
	_, err = newTenantExportService(t).ImportTenant(context.Background(), newMemTenantTarget(), ImportTenantOptions{Bundle: mustEncodeTenantBundle(t, b), Isolation: tenant.IsolationPrefix})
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
	if dst.drops != 1 || !slices.Equal(dst.dropped, res.Databases[:1]) {
		t.Fatalf("DropImportedDatabases called %d times with %v, want once with %v", dst.drops, dst.dropped, res.Databases[:1])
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
	dst.dropErr = stuck

	_, err := newTenantExportService(t).ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationRaft})
	var rbErr *TenantImportRollbackError
	if !errors.Is(err, boom) || !errors.As(err, &rbErr) || !errors.Is(err, stuck) || rbErr.TenantID != "acme" {
		t.Fatalf("err = %v, want the target error joined with *TenantImportRollbackError", err)
	}
}

// TestTenantBundleSignature_TrustedSignerImports exports on one deployment
// and imports on another that trusts the exporter's public key.
func TestTenantBundleSignature_TrustedSignerImports(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD1)
	res := exportAcme(t, keyRef)
	exporter := testTenantBundleSigner(t)
	importer := mustNewBackupService(t, nil, WithTenantBundleSigning(nil, [][]byte{exporter.PublicKey()})).(*BackupService)
	dst := newMemTenantTarget()
	if _, err := importer.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationVolume}); err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if len(dst.dbs["acme"]) != len(res.Databases) {
		t.Fatalf("imported %d databases, want %d", len(dst.dbs["acme"]), len(res.Databases))
	}
}

// TestTenantBundleSignature_Refusals covers every way a bundle's signature
// is refused; none of them writes anything.
func TestTenantBundleSignature_Refusals(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD2)
	exporter := testTenantBundleSigner(t)
	other, err := GenerateTenantBundleSigner()
	if err != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", err)
	}
	untrusted, err := mustNewBackupService(t, nil, WithTenantBundleSigning(other, [][]byte{exporter.PublicKey()})).(*BackupService).
		ExportTenant(context.Background(), tenantExportFixture(), ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenant (untrusted signer): %v", err)
	}
	trusted := exportAcme(t, keyRef)
	mutate := func(src []byte, f func(b *TenantBundle)) []byte {
		b, err := DecodeTenantBundle(src)
		if err != nil {
			t.Fatalf("DecodeTenantBundle: %v", err)
		}
		f(b)
		return mustEncodeTenantBundle(t, b)
	}
	importer := newTenantExportService(t)
	cases := []struct {
		name   string
		svc    *BackupService
		bundle []byte
		reason string
	}{
		{"untrusted signer", importer, untrusted.Bundle, TenantBundleUntrustedSigner},
		{"signer key swapped for a trusted one", importer, mutate(untrusted.Bundle, func(b *TenantBundle) { b.SignerPublicKey = exporter.PublicKey() }), TenantBundleBadSignature},
		{"flipped signature byte", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.Signature[len(b.Signature)/3] ^= 0x01 }), TenantBundleBadSignature},
		{"flipped Ed25519 byte", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.Signature[len(b.Signature)-1] ^= 0x01 }), TenantBundleBadSignature},
		{"truncated signature", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.Signature = b.Signature[:10] }), TenantBundleBadSignature},
		{"no signature", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.Signature = nil }), TenantBundleUnsigned},
		{"no signer", importer, mutate(trusted.Bundle, func(b *TenantBundle) { b.SignerPublicKey = nil }), TenantBundleUnsigned},
		{"empty trust set", mustNewBackupService(t, nil, WithTenantBundleSigning(exporter, nil)).(*BackupService), trusted.Bundle, TenantBundleUntrustedSigner},
		{"no signing configured", mustNewBackupService(t, nil).(*BackupService), trusted.Bundle, TenantBundleUntrustedSigner},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dst := newMemTenantTarget()
			_, err := tc.svc.ImportTenant(context.Background(), dst, ImportTenantOptions{Bundle: tc.bundle, Isolation: tenant.IsolationPrefix})
			var sigErr *TenantBundleSignatureError
			if !errors.As(err, &sigErr) || sigErr.Reason != tc.reason {
				t.Fatalf("err = %v, want *TenantBundleSignatureError %q", err, tc.reason)
			}
			if dst.writes != 0 {
				t.Fatalf("%d writes before the refusal", dst.writes)
			}
		})
	}
}

// TestTenantExport_RefusesWithoutSigningKey: a deployment with no signing
// key configured exports nothing.
func TestTenantExport_RefusesWithoutSigningKey(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD3)
	_, err := mustNewBackupService(t, nil).(*BackupService).ExportTenant(context.Background(), tenantExportFixture(), ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	var want *TenantExportSigningKeyRequiredError
	if !errors.As(err, &want) {
		t.Fatalf("err = %v, want *TenantExportSigningKeyRequiredError", err)
	}
}

// TestLoadTenantBundleSigning reads the signing key and trust set from the
// key directory and refuses paths and malformed keys.
func TestLoadTenantBundleSigning(t *testing.T) {
	dir := t.TempDir()
	signer, err := GenerateTenantBundleSigner()
	if err != nil {
		t.Fatalf("GenerateTenantBundleSigner: %v", err)
	}
	write := func(name string, data []byte) {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}
	write("bundle-signing.key", signer.MarshalSigningKey())
	write("peer.pub", signer.PublicKey())
	write("short.key", []byte("not a key"))

	got, trust, err := LoadTenantBundleSigning(dir, "bundle-signing.key", []string{"peer.pub"})
	if err != nil {
		t.Fatalf("LoadTenantBundleSigning: %v", err)
	}
	if !bytes.Equal(got.PublicKey(), signer.PublicKey()) || len(trust) != 1 || !bytes.Equal(trust[0], signer.PublicKey()) {
		t.Fatal("loaded signer or trust set does not match the files")
	}
	if s, tr, err := LoadTenantBundleSigning("", "", nil); s != nil || tr != nil || err != nil {
		t.Fatalf("unconfigured: got %v %v %v, want nothing", s != nil, tr, err)
	}
	cases := map[string]struct {
		signing string
		trust   []string
	}{
		"path":            {"../bundle-signing.key", nil},
		"missing":         {"absent.key", nil},
		"short key":       {"short.key", nil},
		"bad trusted key": {"", []string{"short.key"}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, _, err := LoadTenantBundleSigning(dir, tc.signing, tc.trust)
			var keyErr *TenantBundleKeyError
			if !errors.As(err, &keyErr) {
				t.Fatalf("err = %v, want *TenantBundleKeyError", err)
			}
		})
	}
	var noDir *BackupKeyDirNotConfiguredError
	if _, _, err := LoadTenantBundleSigning("", "bundle-signing.key", nil); !errors.As(err, &noDir) {
		t.Fatalf("no key dir: err = %v, want *BackupKeyDirNotConfiguredError", err)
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
	if dst.drops != 1 || len(dst.dropped) != 1 || len(dst.created) != 0 || len(dst.dbs) != 0 {
		t.Fatalf("after cancel: drops=%d dropped=%v created=%v dbs=%d, want the import undone", dst.drops, dst.dropped, dst.created, len(dst.dbs))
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

// countingDatabaseViews counts every data-plane view a store resolves:
// a non-zero count means the export reached the tenant's data.
type countingDatabaseViews struct {
	*fakeDatabaseViews
	resolved atomic.Int32
}

func (v *countingDatabaseViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	v.resolved.Add(1)
	return v.fakeDatabaseViews.MVCCService(tenantID, db)
}

func (v *countingDatabaseViews) KVService(tenantID, db string) (KVServicer, error) {
	v.resolved.Add(1)
	return v.fakeDatabaseViews.KVService(tenantID, db)
}

// writeTenantKeyFile writes the tenant's own key-encryption key: the key
// the tenant's DEK keyring wraps under, named by the tenant ID.
func writeTenantKeyFile(t *testing.T, tenantID string) string {
	t.Helper()
	data := make([]byte, 32)
	for i := range data {
		data[i] = 0xA0 + byte(i)
	}
	path := filepath.Join(sharedKeyDir, tenantID)
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	t.Cleanup(func() { _ = os.Remove(path) })
	return tenantID
}

// strictExport exports tenant acme, on isolation under the given cluster
// floor and tenant policy, sealed under keyRef. It returns the export's
// answer and how many data-plane views the store resolved.
func strictExport(t *testing.T, isolation tenant.IsolationType, floor tenant.ClusterIsolationPolicy, policy tenant.TenantIsolationPolicy, keyRef string) (*TenantExportResult, int32, error) {
	t.Helper()
	views := &countingDatabaseViews{fakeDatabaseViews: newFakeDatabaseViews()}
	views.raft["acme"] = isolation == tenant.IsolationRaft
	putThroughView(t, views.fakeDatabaseViews, "acme", "orders", map[string]string{"o/1": "widget"})
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: isolation, IsolationPolicy: policy})
	tenants.floor = floor
	exporter := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, tenants)
	SetTenantTransferStore(exporter, store, store)
	SetTenantTransferViews(exporter, views)
	res, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	return res, views.resolved.Load(), err
}

// TestTenantTransferStore_StrictTenantExportRefusesOperatorKey proves a
// strict tenant's export (DS-11434: its backup stays under the tenant's
// key, never an operator's) refuses a bundle key that is not the
// tenant's own, before any of its data is read, whichever setting made
// the tenant strict.
func TestTenantTransferStore_StrictTenantExportRefusesOperatorKey(t *testing.T) {
	operatorKey := writeTestKeyFile(t, 0xE7)
	for _, tc := range []struct {
		name      string
		isolation tenant.IsolationType
		floor     tenant.ClusterIsolationPolicy
		policy    tenant.TenantIsolationPolicy
	}{
		{name: "tenant policy strict", isolation: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyOperatorAccess, policy: tenant.TenantIsolationPolicyStrict},
		{name: "cluster floor strict", isolation: tenant.IsolationRaft, floor: tenant.ClusterIsolationPolicyStrict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, resolved, err := strictExport(t, tc.isolation, tc.floor, tc.policy, operatorKey)
			var refused *TenantExportStrictKeyError
			if !errors.As(err, &refused) {
				t.Fatalf("export err = %v, want *TenantExportStrictKeyError", err)
			}
			if refused.TenantID != "acme" {
				t.Fatalf("refusal names tenant %q, want acme", refused.TenantID)
			}
			if strings.Contains(err.Error(), operatorKey) {
				t.Fatalf("refusal %q repeats the key reference it was given", err)
			}
			if resolved != 0 {
				t.Fatalf("the refused export resolved %d data-plane views; it must read nothing", resolved)
			}
		})
	}
}

// TestTenantTransferStore_StrictTenantExportUnderTenantKey proves a
// strict tenant's export sealed under the tenant's own key succeeds and
// carries its data.
func TestTenantTransferStore_StrictTenantExportUnderTenantKey(t *testing.T) {
	res, _, err := strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, writeTenantKeyFile(t, "acme"))
	if err != nil {
		t.Fatalf("export under the tenant's key: %v", err)
	}
	if got := res.Databases; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("exported databases = %v, want [orders]", got)
	}
	bundle, err := DecodeTenantBundle(res.Bundle)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	if bundle.KeyRef != "acme" {
		t.Fatalf("bundle sealed under %q, want the tenant's key acme", bundle.KeyRef)
	}
}

// TestTenantTransferStore_NonStrictExportTakesOperatorKey proves the
// rule binds only a strict isolated tenant: an operator-access tenant,
// and a shared (prefix) tenant whatever its policy (the isolation policy
// governs isolated tenants only), export under an operator's key.
func TestTenantTransferStore_NonStrictExportTakesOperatorKey(t *testing.T) {
	operatorKey := writeTestKeyFile(t, 0xE8)
	for _, tc := range []struct {
		name      string
		isolation tenant.IsolationType
		floor     tenant.ClusterIsolationPolicy
		policy    tenant.TenantIsolationPolicy
	}{
		{name: "operator-access barrier", isolation: tenant.IsolationBarrier, floor: tenant.ClusterIsolationPolicyOperatorAccess},
		{name: "unset floor volume", isolation: tenant.IsolationVolume, floor: tenant.ClusterIsolationPolicyUnset},
		{name: "strict prefix", isolation: tenant.IsolationPrefix, floor: tenant.ClusterIsolationPolicyStrict, policy: tenant.TenantIsolationPolicyStrict},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := strictExport(t, tc.isolation, tc.floor, tc.policy, operatorKey); err != nil {
				t.Fatalf("export under an operator key: %v", err)
			}
		})
	}
}

// TestTenantTransferStore_StrictExportFailsClosed proves an export whose
// tenant's isolation policy cannot be decided (the cluster floor does not
// read) is refused before any data is read, never let through as
// operator-access.
func TestTenantTransferStore_StrictExportFailsClosed(t *testing.T) {
	views := &countingDatabaseViews{fakeDatabaseViews: newFakeDatabaseViews()}
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationBarrier})
	tenants.floorErr = errors.New("floor unreadable")
	exporter := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, tenants)
	SetTenantTransferStore(exporter, store, store)
	SetTenantTransferViews(exporter, views)
	_, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE9)})
	if err == nil || !strings.Contains(err.Error(), "floor unreadable") {
		t.Fatalf("export err = %v, want the floor read's failure", err)
	}
	if n := views.resolved.Load(); n != 0 {
		t.Fatalf("the refused export resolved %d data-plane views; it must read nothing", n)
	}
}
