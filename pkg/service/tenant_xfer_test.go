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

package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/auth"
	"github.com/jeremyhahn/go-qrdb/pkg/cert/certtest"
	"github.com/jeremyhahn/go-qrdb/pkg/consistency"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant/tenanttest"
	"github.com/jeremyhahn/go-qrdb/pkg/user"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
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

// tenantDEKDirKEK writes the tenant's own key-encryption key into a DEK
// key directory of its own, under the tenant ID as the backup-directory
// key writeTenantKeyFile writes is, but with different bytes, and returns
// that directory's provider and the store binding that resolves it
// through a keyring whose current version wraps under it.
func tenantDEKDirKEK(t *testing.T, tenantID string) (*keywrap.SoftwareProvider, func(ctx context.Context, tenantID string) (keywrap.Provider, string, error)) {
	t.Helper()
	dir := t.TempDir()
	data := make([]byte, 32)
	for i := range data {
		data[i] = 0x31 + byte(i)
	}
	if err := os.WriteFile(filepath.Join(dir, tenantID), data, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	provider, err := keywrap.NewSoftwareProvider(dir)
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	t.Cleanup(func() { _ = provider.Close() })
	registry := keywrap.NewRegistry()
	if err := registry.Register(keywrap.SoftwareProviderID, func() (keywrap.Provider, error) { return provider, nil }); err != nil {
		t.Fatalf("Register: %v", err)
	}
	status := func(_ context.Context, id string) (*dek.Status, error) {
		return &dek.Status{TenantID: id, Current: 1, Versions: []dek.VersionInfo{{Version: 1, ProviderID: keywrap.SoftwareProviderID, KeyRef: id}}}, nil
	}
	return provider, tenantKeyringKEK(status, registry)
}

// strictExport exports tenant acme, on isolation under the given cluster
// floor and tenant policy, sealed under keyRef, by a store whose DEK
// keyring binding is kek (nil: none). It returns the export's answer and
// how many data-plane views the store resolved.
func strictExport(t *testing.T, isolation tenant.IsolationType, floor tenant.ClusterIsolationPolicy, policy tenant.TenantIsolationPolicy, keyRef string, kek func(ctx context.Context, tenantID string) (keywrap.Provider, string, error)) (*TenantExportResult, int32, error) {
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
	store.kek = kek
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
			_, kek := tenantDEKDirKEK(t, "acme")
			_, resolved, err := strictExport(t, tc.isolation, tc.floor, tc.policy, operatorKey, kek)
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
// strict tenant's export is sealed under the key its DEK keyring wraps
// under (the DEK key directory's), never under the backup key directory's
// key file of the same name, and carries its data.
func TestTenantTransferStore_StrictTenantExportUnderTenantKey(t *testing.T) {
	keyRef := writeTenantKeyFile(t, "acme")
	dekDir, kek := tenantDEKDirKEK(t, "acme")
	res, _, err := strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, keyRef, kek)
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
	if _, err := dekDir.Unwrap(context.Background(), "acme", bundle.WrappedDEK); err != nil {
		t.Fatalf("the bundle does not open under the tenant's DEK-directory key: %v", err)
	}
	backupDir, err := keywrap.NewSoftwareProvider(sharedKeyDir)
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	t.Cleanup(func() { _ = backupDir.Close() })
	if _, err := backupDir.Unwrap(context.Background(), "acme", bundle.WrappedDEK); err == nil {
		t.Fatal("the bundle opens under the backup-directory key of the tenant's name; it must be sealed only under the tenant's DEK-keyring key")
	}
}

// TestTenantTransferStore_StrictExportWithoutKeyringRefused proves a
// strict tenant's export under the tenant's key reference is refused,
// before any data is read, when the store cannot resolve the tenant's
// DEK-keyring key: a backup-directory key file of the tenant's name never
// stands in for it.
func TestTenantTransferStore_StrictExportWithoutKeyringRefused(t *testing.T) {
	keyRef := writeTenantKeyFile(t, "acme")
	_, resolved, err := strictExport(t, tenant.IsolationBarrier, tenant.ClusterIsolationPolicyStrict, tenant.TenantIsolationPolicyInherit, keyRef, nil)
	var refused *TenantExportStrictKeyError
	if !errors.As(err, &refused) {
		t.Fatalf("export err = %v, want *TenantExportStrictKeyError", err)
	}
	if resolved != 0 {
		t.Fatalf("the refused export resolved %d data-plane views; it must read nothing", resolved)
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
			if _, _, err := strictExport(t, tc.isolation, tc.floor, tc.policy, operatorKey, nil); err != nil {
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

// mustEncodeTenantBundle encodes b, failing the test on a framing refusal.
func mustEncodeTenantBundle(t *testing.T, b *TenantBundle) []byte {
	t.Helper()
	out, err := EncodeTenantBundle(b)
	if err != nil {
		t.Fatalf("EncodeTenantBundle: %v", err)
	}
	return out
}

// withFieldLimit lowers the length-prefix limit for one test, so the
// refusal is checked without a 4 GiB field.
func withFieldLimit(t *testing.T, limit uint64) {
	t.Helper()
	old := maxLenPrefixedField
	maxLenPrefixedField = limit
	t.Cleanup(func() { maxLenPrefixedField = old })
}

func TestEncodeTenantBundle_RefusesFieldOverTheLimit(t *testing.T) {
	withFieldLimit(t, 8)
	at := &TenantBundle{BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: make([]byte, 8)}}}
	if _, err := EncodeTenantBundle(at); err != nil {
		t.Fatalf("EncodeTenantBundle at the limit: %v", err)
	}
	over := &TenantBundle{BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: make([]byte, 9)}}}
	_, err := EncodeTenantBundle(over)
	var tooLarge *LenPrefixedFieldTooLargeError
	if !errors.As(err, &tooLarge) || tooLarge.Size != 9 {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError(9)", err)
	}
	manifest := &TenantBundle{BundleID: "b", SealedManifest: make([]byte, 9)}
	if _, err := EncodeTenantBundle(manifest); !errors.As(err, &tooLarge) {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError for the manifest", err)
	}
}

func TestEncodeTenantDatabaseSnapshot_RefusesFieldOverTheLimit(t *testing.T) {
	withFieldLimit(t, 64)
	if _, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []tenantDatabasePair{{Key: []byte("k"), Value: make([]byte, 64)}}); err != nil {
		t.Fatalf("encode at the limit: %v", err)
	}
	_, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []tenantDatabasePair{{Key: []byte("k"), Value: make([]byte, 65)}})
	var tooLarge *LenPrefixedFieldTooLargeError
	if !errors.As(err, &tooLarge) {
		t.Fatalf("err = %v, want *LenPrefixedFieldTooLargeError", err)
	}
}

func TestDecodeTenantBundle_LengthAtTheBoundary(t *testing.T) {
	b := &TenantBundle{FormatVersion: tenantBundleFormatVersion, BundleID: "b", TenantID: "t", Databases: []tenantBundleEntry{{Name: "db", Stored: []byte("xyz")}}}
	enc := mustEncodeTenantBundle(t, b)
	// The last field's prefix claims one byte more than remains.
	cut := enc[:len(enc)-1]
	var malformed *TenantBundleMalformedError
	if _, err := DecodeTenantBundle(cut); !errors.As(err, &malformed) {
		t.Fatalf("err = %v, want *TenantBundleMalformedError", err)
	}
	// A prefix of 0xFFFFFFFF never wraps the slice bounds.
	huge := append(append([]byte(nil), enc[:len(enc)-7]...), 0xFF, 0xFF, 0xFF, 0xFF, 'x', 'y', 'z')
	if _, err := DecodeTenantBundle(huge); !errors.As(err, &malformed) {
		t.Fatalf("err = %v, want *TenantBundleMalformedError", err)
	}
	got, err := DecodeTenantBundle(enc)
	if err != nil || len(got.Databases) != 1 || string(got.Databases[0].Stored) != "xyz" {
		t.Fatalf("DecodeTenantBundle = %+v, %v", got, err)
	}
}

// wireCapBytes is the smallest of the transports' message caps (gRPC,
// REST, QUIC and MCP all admit 4 MiB): a bundle above it cannot travel as
// one message on any of them.
const wireCapBytes = 4 << 20

// sessionTransfer is an exporting and an importing BackupService over
// real database managers.
type sessionTransfer struct {
	exporter   *BackupService
	importer   *BackupService
	dstMgr     *database.Manager
	dstTenants undoingTransferTenants
	keyRef     string
	bulk       map[string]string
}

// newSessionTransfer seeds tenant acme with a small database and a bulk
// one of incompressible values large enough that its bundle exceeds
// wireCapBytes.
func newSessionTransfer(t *testing.T) *sessionTransfer {
	t.Helper()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	bulk := make(map[string]string, 80)
	for i := 0; i < 80; i++ {
		v := make([]byte, 64<<10)
		if _, err := rand.Read(v); err != nil {
			t.Fatalf("rand: %v", err)
		}
		bulk[fmt.Sprintf("b/%03d", i)] = string(v)
	}
	seedTransferDatabase(t, srcMgr, "acme", "bulk", bulk)
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)

	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants))
	SetTenantTransferStore(importer, dstStore, dstStore)
	return &sessionTransfer{
		exporter: exporter, importer: importer, dstMgr: dstMgr, dstTenants: dstTenants,
		keyRef: writeTestKeyFile(t, 0xEA), bulk: bulk,
	}
}

// download reads an export transfer to its end, chunk by chunk, failing
// when a chunk is larger than TenantTransferChunkBytes.
func download(t *testing.T, ctx context.Context, svc *BackupService, transferID string, size uint64) []byte {
	t.Helper()
	var out []byte
	for {
		chunk, err := svc.ReadTenantExport(ctx, transferID, uint64(len(out)))
		if err != nil {
			t.Fatalf("ReadTenantExport at %d: %v", len(out), err)
		}
		if len(chunk.Data) > TenantTransferChunkBytes {
			t.Fatalf("export chunk of %d bytes, want at most %d", len(chunk.Data), TenantTransferChunkBytes)
		}
		out = append(out, chunk.Data...)
		if chunk.EOF {
			break
		}
		if len(chunk.Data) == 0 {
			t.Fatalf("empty chunk before the end at %d of %d", len(out), size)
		}
	}
	if uint64(len(out)) != size {
		t.Fatalf("downloaded %d bytes, the export announced %d", len(out), size)
	}
	return out
}

// upload stages bundle in TenantTransferChunkBytes pieces.
func upload(t *testing.T, ctx context.Context, svc *BackupService, transferID string, bundle []byte) {
	t.Helper()
	for seq := uint64(0); len(bundle) > 0; seq++ {
		n := min(len(bundle), TenantTransferChunkBytes)
		if err := svc.AppendTenantImport(ctx, transferID, seq, bundle[:n]); err != nil {
			t.Fatalf("AppendTenantImport seq %d: %v", seq, err)
		}
		bundle = bundle[n:]
	}
}

func sessionAdmin() *OnboardTenantRequest {
	return &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}
}

// TestTenantTransferSession_RoundTripOverWireCap moves a bundle larger
// than every transport's message cap through an export transfer and an
// import transfer, no piece larger than TenantTransferChunkBytes, and the
// imported tenant holds every pair.
func TestTenantTransferSession_RoundTripOverWireCap(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)

	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	if exp.TransferID == "" || len(exp.Bundle) != 0 {
		t.Fatalf("export of %d bytes: transfer %q, inline %d bytes; want a transfer and nothing inline", exp.Size, exp.TransferID, len(exp.Bundle))
	}
	if exp.Size <= wireCapBytes {
		t.Fatalf("bundle is %d bytes, want more than %d for this test to mean anything", exp.Size, wireCapBytes)
	}
	bundle := download(t, ctx, x.exporter, exp.TransferID, exp.Size)
	if _, err := DecodeTenantBundle(bundle); err != nil {
		t.Fatalf("downloaded bundle does not decode: %v", err)
	}
	// The final read released the transfer.
	var notFound *TenantTransferNotFoundError
	if _, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0); !errors.As(err, &notFound) {
		t.Fatalf("read after the end = %v, want TenantTransferNotFoundError", err)
	}

	id, err := x.importer.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	upload(t, ctx, x.importer, id, bundle)
	if _, err := x.dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant exists before commit: %v", err)
	}
	res, err := x.importer.CommitTenantImport(ctx, id)
	if err != nil {
		t.Fatalf("CommitTenantImport: %v", err)
	}
	if res.TenantID != "acme" || len(res.Databases) != 2 {
		t.Fatalf("imported = %+v, want acme with two databases", res)
	}
	if got := readTransferDatabase(t, x.dstMgr, "acme", "bulk"); !equalStringMaps(got, x.bulk) {
		t.Fatalf("bulk database: %d pairs imported, want %d equal pairs", len(got), len(x.bulk))
	}
	if _, err := x.importer.CommitTenantImport(ctx, id); !errors.As(err, &notFound) {
		t.Fatalf("second commit = %v, want TenantTransferNotFoundError", err)
	}
}

// TestTenantTransferSession_SmallExportInline: a bundle that fits one
// chunk comes back inline, with no transfer left open.
func TestTenantTransferSession_SmallExportInline(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", map[string]string{"o/1": "widget"})
	svc := newTenantExportService(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationPrefix}), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	exp, err := svc.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xEB)})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	if exp.TransferID != "" || len(exp.Bundle) == 0 || uint64(len(exp.Bundle)) != exp.Size {
		t.Fatalf("small export: transfer %q, inline %d of %d bytes; want the whole bundle inline", exp.TransferID, len(exp.Bundle), exp.Size)
	}
	if n := svc.openTenantTransfers(); n != 0 {
		t.Fatalf("%d transfers open after an inline export, want 0", n)
	}
}

// TestTenantTransferSession_TamperedChunkNeverPublishes: a bundle whose
// last staged chunk was altered is verified in full at commit and
// refused, and no tenant is created.
func TestTenantTransferSession_TamperedChunkNeverPublishes(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)
	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	bundle := download(t, ctx, x.exporter, exp.TransferID, exp.Size)
	bundle[len(bundle)-1] ^= 0x01

	id, err := x.importer.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	upload(t, ctx, x.importer, id, bundle)
	_, err = x.importer.CommitTenantImport(ctx, id)
	var tampered *TenantBundleTamperedError
	if !errors.As(err, &tampered) {
		t.Fatalf("commit of a tampered bundle = %v, want TenantBundleTamperedError", err)
	}
	if _, err := x.dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("a refused bundle left its tenant behind: %v", err)
	}
	if names, _ := x.dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("a refused bundle left databases behind: %v", names)
	}
}

// TestTenantTransferSession_AppendSequence: each chunk must be the next
// in sequence; a replay of the last chunk with the same bytes is a no-op,
// anything else is refused and stages nothing.
func TestTenantTransferSession_AppendSequence(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var seqErr *TenantTransferSequenceError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("b")); !errors.As(err, &seqErr) {
		t.Fatalf("first append at seq 1 = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("a")); err != nil {
		t.Fatalf("append seq 0: %v", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("a")); err != nil {
		t.Fatalf("identical replay of seq 0: %v", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("x")); !errors.As(err, &seqErr) {
		t.Fatalf("replay of seq 0 with other bytes = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 2, []byte("c")); !errors.As(err, &seqErr) {
		t.Fatalf("append skipping seq 1 = %v, want TenantTransferSequenceError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("b")); err != nil {
		t.Fatalf("append seq 1: %v", err)
	}
	if got := svc.stagedTenantImport(id); !bytes.Equal(got, []byte("ab")) {
		t.Fatalf("staged %q, want %q", got, "ab")
	}
}

// TestTenantTransferSession_Limits: a chunk over TenantTransferChunkBytes
// and an empty chunk are refused; a bundle over the size cap is refused
// and its transfer released; Begin with a bundle inline or an unknown
// rung is refused.
func TestTenantTransferSession_Limits(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)

	var inline *TenantTransferInlineBundleError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Bundle: []byte("x"), Isolation: tenant.IsolationPrefix}); !errors.As(err, &inline) {
		t.Fatalf("Begin with an inline bundle = %v, want TenantTransferInlineBundleError", err)
	}
	var isoErr *TenantImportIsolationError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: "shard"}); !errors.As(err, &isoErr) {
		t.Fatalf("Begin on an unknown rung = %v, want TenantImportIsolationError", err)
	}

	id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix, FirstAdmin: sessionAdmin()})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var chunkErr *TenantTransferChunkError
	if err := svc.AppendTenantImport(ctx, id, 0, make([]byte, TenantTransferChunkBytes+1)); !errors.As(err, &chunkErr) {
		t.Fatalf("oversized chunk = %v, want TenantTransferChunkError", err)
	}
	if err := svc.AppendTenantImport(ctx, id, 0, nil); !errors.As(err, &chunkErr) {
		t.Fatalf("empty chunk = %v, want TenantTransferChunkError", err)
	}

	svc.transferMaxBytes = 3
	if err := svc.AppendTenantImport(ctx, id, 0, []byte("ab")); err != nil {
		t.Fatalf("append within the cap: %v", err)
	}
	var tooLarge *TenantTransferTooLargeError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("cd")); !errors.As(err, &tooLarge) {
		t.Fatalf("append over the cap = %v, want TenantTransferTooLargeError", err)
	}
	var notFound *TenantTransferNotFoundError
	if err := svc.AppendTenantImport(ctx, id, 1, []byte("c")); !errors.As(err, &notFound) {
		t.Fatalf("append after the cap refusal = %v, want TenantTransferNotFoundError", err)
	}
}

// TestTenantTransferSession_OpenLimit: no more than
// TenantTransferMaxOpen transfers are open on a node at once, and an
// abort frees a slot.
func TestTenantTransferSession_OpenLimit(t *testing.T) {
	ctx := context.Background()
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	var first string
	for i := 0; i < TenantTransferMaxOpen; i++ {
		id, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix})
		if err != nil {
			t.Fatalf("Begin %d: %v", i, err)
		}
		if i == 0 {
			first = id
		}
	}
	var limit *TenantTransferLimitError
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); !errors.As(err, &limit) {
		t.Fatalf("Begin over the limit = %v, want TenantTransferLimitError", err)
	}
	if err := svc.AbortTenantImport(ctx, first); err != nil {
		t.Fatalf("AbortTenantImport: %v", err)
	}
	if _, err := svc.BeginTenantImport(ctx, ImportTenantOptions{Isolation: tenant.IsolationPrefix}); err != nil {
		t.Fatalf("Begin after an abort: %v", err)
	}
}

// TestTenantTransferSession_OwnerAndExpiry: a transfer answers only the
// identity that began it, and one idle past TenantTransferIdleTimeout is
// gone.
func TestTenantTransferSession_OwnerAndExpiry(t *testing.T) {
	svc := newTenantExportService(t)
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	SetTenantTransferStore(svc, store, store)
	now := time.Unix(1_000_000, 0)
	svc.transferNow = func() time.Time { return now }

	alice := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "alice"})
	bob := auth.WithIdentity(context.Background(), &auth.Identity{Subject: "bob"})
	id, err := svc.BeginTenantImport(alice, ImportTenantOptions{Isolation: tenant.IsolationPrefix})
	if err != nil {
		t.Fatalf("BeginTenantImport: %v", err)
	}
	var notFound *TenantTransferNotFoundError
	if err := svc.AppendTenantImport(bob, id, 0, []byte("a")); !errors.As(err, &notFound) {
		t.Fatalf("append by another identity = %v, want TenantTransferNotFoundError", err)
	}
	if err := svc.AbortTenantImport(bob, id); !errors.As(err, &notFound) {
		t.Fatalf("abort by another identity = %v, want TenantTransferNotFoundError", err)
	}
	if err := svc.AppendTenantImport(alice, id, 0, []byte("a")); err != nil {
		t.Fatalf("append by the owner: %v", err)
	}
	now = now.Add(TenantTransferIdleTimeout + time.Second)
	if err := svc.AppendTenantImport(alice, id, 1, []byte("b")); !errors.As(err, &notFound) {
		t.Fatalf("append after the idle timeout = %v, want TenantTransferNotFoundError", err)
	}
	if n := svc.openTenantTransfers(); n != 0 {
		t.Fatalf("%d transfers open after expiry, want 0", n)
	}
}

// TestTenantTransferSession_ReadOffset: a read past the end is refused,
// and an earlier offset may be read again until the end is reached.
func TestTenantTransferSession_ReadOffset(t *testing.T) {
	ctx := context.Background()
	x := newSessionTransfer(t)
	exp, err := x.exporter.BeginTenantExport(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: x.keyRef})
	if err != nil {
		t.Fatalf("BeginTenantExport: %v", err)
	}
	var offErr *TenantTransferOffsetError
	if _, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, exp.Size+1); !errors.As(err, &offErr) {
		t.Fatalf("read past the end = %v, want TenantTransferOffsetError", err)
	}
	a, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0)
	if err != nil {
		t.Fatalf("read 0: %v", err)
	}
	b, err := x.exporter.ReadTenantExport(ctx, exp.TransferID, 0)
	if err != nil {
		t.Fatalf("re-read 0: %v", err)
	}
	if !bytes.Equal(a.Data, b.Data) || a.EOF {
		t.Fatalf("re-read of offset 0 differs or claims the end")
	}
}

// fakeTransferTenants is an in-memory TenantTransferTenants that records
// undone creates.
type fakeTransferTenants struct {
	mu      sync.Mutex
	tenants map[string]*tenant.TenantInfo
	undone  []string
	deleted []string
	noUndo  bool
	// floor is the cluster isolation-policy floor; floorErr fails its
	// read.
	floor    tenant.ClusterIsolationPolicy
	floorErr error
}

func (f *fakeTransferTenants) ClusterIsolationPolicy(context.Context) (tenant.ClusterIsolationPolicy, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.floorErr != nil {
		return "", f.floorErr
	}
	if f.floor == tenant.ClusterIsolationPolicyUnset {
		return tenant.ClusterIsolationPolicyOperatorAccess, nil
	}
	return f.floor, nil
}

func newFakeTransferTenants(infos ...*tenant.TenantInfo) *fakeTransferTenants {
	f := &fakeTransferTenants{tenants: map[string]*tenant.TenantInfo{}}
	for _, info := range infos {
		f.tenants[info.ID] = info
	}
	return f
}

func (f *fakeTransferTenants) GetTenant(_ context.Context, id string) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	info, ok := f.tenants[id]
	if !ok {
		return nil, tenant.ErrTenantNotFound
	}
	return info, nil
}

func (f *fakeTransferTenants) CreateTenant(_ context.Context, id, name string, iso tenant.IsolationType, _ ...tenant.CreateTenantOption) (*tenant.TenantInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.tenants[id]; ok {
		return nil, errors.New("tenant exists")
	}
	info := &tenant.TenantInfo{ID: id, Name: name, IsolationType: iso}
	f.tenants[id] = info
	return info, nil
}

func (f *fakeTransferTenants) DeleteTenant(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tenants, id)
	f.deleted = append(f.deleted, id)
	return nil
}

// undoingTransferTenants adds UndoCreateTenant.
type undoingTransferTenants struct{ *fakeTransferTenants }

func (f undoingTransferTenants) UndoCreateTenant(_ context.Context, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.tenants, id)
	f.undone = append(f.undone, id)
	return nil
}

func (undoingTransferTenants) UndoAvailable() error { return nil }

func newTransferManager(t *testing.T) *database.Manager {
	t.Helper()
	mgr := databasetest.NewManager(slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
	t.Cleanup(func() { _ = mgr.Close() })
	return mgr
}

// onboardingFunc adapts a function to a TenantOnboardingServicer.
type onboardingFunc func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error)

func (f onboardingFunc) OnboardTenant(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
	return f(ctx, req)
}

// fakeTransferOnboarding creates an imported tenant on tenants with a
// first-admin binder that binds nothing, for the tests that are not about
// the first admin.
func fakeTransferOnboarding(tenants TenantTransferTenants) TenantTransferStoreOption {
	return WithTenantImportOnboarding(func() TenantOnboardingServicer {
		return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
			info, err := tenants.CreateTenant(ctx, req.ID, req.Name, req.IsolationType, tenanttest.FirstAdmin())
			if err != nil {
				return nil, err
			}
			if req.beforeActivate != nil {
				if err := req.beforeActivate(ctx, info); err != nil {
					if u, ok := tenants.(tenantUndoer); ok {
						_ = u.UndoCreateTenant(ctx, req.ID)
					}
					return nil, err
				}
			}
			return &OnboardTenantResult{Tenant: info, Admin: TenantAdminCredential{Username: req.AdminUsername}}, nil
		})
	})
}

func seedTransferDatabase(t *testing.T, mgr *database.Manager, tenantID, name string, kvs map[string]string) {
	t.Helper()
	db, err := mgr.Create(database.DatabaseConfig{TenantID: tenantID, Name: name, Backend: database.BackendMemory})
	if err != nil {
		t.Fatalf("create %s/%s: %v", tenantID, name, err)
	}
	for k, v := range kvs {
		if err := db.Backend().Put(context.Background(), []byte(k), []byte(v)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
}

func readTransferDatabase(t *testing.T, mgr *database.Manager, tenantID, name string) map[string]string {
	t.Helper()
	db, err := mgr.GetOwned(name, tenantID)
	if err != nil {
		t.Fatalf("get %s/%s: %v", tenantID, name, err)
	}
	kvs, err := db.Backend().Range(context.Background(), []byte{}, nil, 0)
	if err != nil {
		t.Fatalf("range %s/%s: %v", tenantID, name, err)
	}
	out := make(map[string]string, len(kvs))
	for _, kv := range kvs {
		out[string(kv.Key)] = string(kv.Value)
	}
	return out
}

func equalStringMaps(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || w != v {
			return false
		}
	}
	return true
}

// TestTenantTransferStore_ExportImportRoundTrip exports a tenant's real
// databases from one manager and imports them into another: the
// importing side holds the same tenant, the same databases and the same
// pairs.
func TestTenantTransferStore_ExportImportRoundTrip(t *testing.T) {
	ctx := context.Background()
	orders := map[string]string{"o/1": "widget", "o/2": "gadget", "o/\x00bin": "\x00\xff"}
	users := map[string]string{"u/alice": "admin"}

	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", orders)
	seedTransferDatabase(t, srcMgr, "acme", "users", users)
	seedTransferDatabase(t, srcMgr, "other", "secret", map[string]string{"k": "not acme's"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)

	keyRef := writeTestKeyFile(t, 0xE1)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != "users" {
		t.Fatalf("exported databases = %v, want [orders users]", got)
	}

	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants))
	SetTenantTransferStore(importer, dstStore, dstStore)
	imported, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationBarrier, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}})
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" || imported.Isolation != tenant.IsolationBarrier {
		t.Fatalf("imported = %+v, want acme on barrier", imported)
	}
	info, err := dstTenants.GetTenant(ctx, "acme")
	if err != nil || info.Name != "Acme" || info.IsolationType != tenant.IsolationBarrier {
		t.Fatalf("imported tenant = %+v (%v), want Acme on barrier", info, err)
	}
	names, err := dstMgr.TenantDatabases(ctx, "acme")
	if err != nil {
		t.Fatalf("TenantDatabases: %v", err)
	}
	sort.Strings(names)
	if len(names) != 2 || names[0] != "orders" || names[1] != "users" {
		t.Fatalf("imported databases = %v, want [orders users]", names)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); !equalStringMaps(got, orders) {
		t.Fatalf("orders = %v, want %v", got, orders)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "users"); !equalStringMaps(got, users) {
		t.Fatalf("users = %v, want %v", got, users)
	}
	if others, _ := dstMgr.TenantDatabases(ctx, "other"); len(others) != 0 {
		t.Fatalf("another tenant's databases were imported: %v", others)
	}
}

// fakeDatabaseViews is a TenantDatabaseViews over in-memory revisioned
// stores shaped as the server's registry shapes them: every
// prefix-isolated database is a "<tenant>/<db>/" namespace of one shared
// store, and every raft-isolated database is its own store with no
// prefix. Every write takes the next store-global revision, so a read at
// a revision sees the store as it was then; leases expire on expire().
type fakeDatabaseViews struct {
	mu        sync.Mutex
	raft      map[string]bool // tenant -> served from per-database shards
	stores    map[string]map[string][]fakeVersion
	rev       int64
	compacted int64
	leases    map[int64]int64 // lease id -> remaining TTL
	nextLease int64
	// onRevision runs once, unlocked, after CurrentRevision answers: a
	// write a concurrent client makes while a snapshot is being read.
	onRevision func()
}

type fakeVersion struct {
	rev     int64
	value   []byte
	deleted bool
	lease   int64
}

func newFakeDatabaseViews() *fakeDatabaseViews {
	return &fakeDatabaseViews{raft: map[string]bool{}, stores: map[string]map[string][]fakeVersion{}, leases: map[int64]int64{}, nextLease: 100}
}

func (v *fakeDatabaseViews) view(tenantID, db string) *fakeDatabaseView {
	v.mu.Lock()
	defer v.mu.Unlock()
	store, prefix := "shared", tenant.ComposeNamespace(tenantID, db)
	if v.raft[tenantID] {
		store, prefix = "shard:"+tenantID+"/"+db, ""
	}
	if v.stores[store] == nil {
		v.stores[store] = map[string][]fakeVersion{}
	}
	return &fakeDatabaseView{views: v, store: store, prefix: prefix}
}

func (v *fakeDatabaseViews) MVCCService(tenantID, db string) (MVCCKVServicer, error) {
	if err := v.refuseRaftDefault(tenantID, db); err != nil {
		return nil, err
	}
	return v.view(tenantID, db), nil
}

func (v *fakeDatabaseViews) KVService(tenantID, db string) (KVServicer, error) {
	if err := v.refuseRaftDefault(tenantID, db); err != nil {
		return nil, err
	}
	return v.view(tenantID, db), nil
}

// errFakeRaftDefault is what the server's registry answers for the empty
// database name of a raft-isolated tenant: every database there is its
// own shard, and no shard is placed under the empty name.
var errFakeRaftDefault = errors.New("placement: database name must not be empty")

func (v *fakeDatabaseViews) refuseRaftDefault(tenantID, db string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.raft[tenantID] && db == "" {
		return errFakeRaftDefault
	}
	return nil
}

func (v *fakeDatabaseViews) LeaseService(string, string) (LeaseServicer, error) {
	return fakeLeases{views: v}, nil
}

// expire ends lease id as its TTL running out would: every key attached
// to it is deleted.
func (v *fakeDatabaseViews) expire(id int64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	delete(v.leases, id)
	for _, keys := range v.stores {
		for k, versions := range keys {
			last := versions[len(versions)-1]
			if !last.deleted && last.lease == id {
				v.rev++
				keys[k] = append(versions, fakeVersion{rev: v.rev, deleted: true})
			}
		}
	}
}

type fakeLeases struct {
	LeaseServicer
	views *fakeDatabaseViews
}

func (l fakeLeases) Grant(_ context.Context, ttl int64) (*lease.Lease, error) {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	l.views.nextLease++
	l.views.leases[l.views.nextLease] = ttl
	return &lease.Lease{ID: l.views.nextLease, TTL: ttl, GrantedTTL: ttl, RemainingTTL: ttl}, nil
}

func (l fakeLeases) TimeToLive(_ context.Context, id int64) (*lease.Lease, error) {
	l.views.mu.Lock()
	defer l.views.mu.Unlock()
	ttl, ok := l.views.leases[id]
	if !ok {
		return nil, &lease.NotFoundError{ID: id}
	}
	return &lease.Lease{ID: id, TTL: ttl, RemainingTTL: ttl}, nil
}

// fakeDatabaseView is one database's view. Only the calls the transfer
// store makes are implemented; any other panics on the nil embedded
// interface.
type fakeDatabaseView struct {
	MVCCKVServicer
	views  *fakeDatabaseViews
	store  string
	prefix string
}

func (f *fakeDatabaseView) Put(ctx context.Context, key string, value []byte) error {
	_, err := f.PutWithLease(ctx, key, value, 0)
	return err
}

func (f *fakeDatabaseView) PutWithLease(_ context.Context, key string, value []byte, leaseID int64) (*KeyValue, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	if _, ok := f.views.leases[leaseID]; leaseID != 0 && !ok {
		return nil, &lease.NotFoundError{ID: leaseID}
	}
	f.views.rev++
	k := f.prefix + key
	f.views.stores[f.store][k] = append(f.views.stores[f.store][k], fakeVersion{rev: f.views.rev, value: append([]byte(nil), value...), lease: leaseID})
	return &KeyValue{Key: []byte(key), Value: value, ModRevision: f.views.rev, LeaseID: leaseID}, nil
}

// at returns key's version as of rev; ok is false when it did not exist.
func (f *fakeDatabaseView) at(k string, rev int64) (fakeVersion, bool) {
	var found fakeVersion
	ok := false
	for _, ver := range f.views.stores[f.store][k] {
		if ver.rev <= rev {
			found, ok = ver, !ver.deleted
		}
	}
	return found, ok
}

func (f *fakeDatabaseView) Get(_ context.Context, key string) ([]byte, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	ver, ok := f.at(f.prefix+key, f.views.rev)
	if !ok {
		return nil, &KeyNotFoundError{Key: key}
	}
	return append([]byte(nil), ver.value...), nil
}

func (f *fakeDatabaseView) ListAll(_ context.Context, prefix string) ([]string, error) {
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	var keys []string
	for k := range f.views.stores[f.store] {
		if _, ok := f.at(k, f.views.rev); ok && strings.HasPrefix(k, f.prefix+prefix) {
			keys = append(keys, k[len(f.prefix):])
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func (f *fakeDatabaseView) CurrentRevision(context.Context) (int64, error) {
	f.views.mu.Lock()
	rev, hook := f.views.rev, f.views.onRevision
	f.views.onRevision = nil
	f.views.mu.Unlock()
	if hook != nil {
		hook()
	}
	return rev, nil
}

func (f *fakeDatabaseView) Range(_ context.Context, start, end []byte, opts ...RangeOption) ([]*KeyValue, int64, int64, error) {
	ro := ApplyRangeOptions(opts)
	f.views.mu.Lock()
	defer f.views.mu.Unlock()
	rev := f.views.rev
	if ro.Revision != 0 {
		rev = ro.Revision
	}
	if rev < f.views.compacted {
		return nil, 0, 0, &RevisionCompactedError{Requested: rev, Compacted: f.views.compacted}
	}
	var out []*KeyValue
	for k := range f.views.stores[f.store] {
		if !strings.HasPrefix(k, f.prefix) {
			continue
		}
		rel := k[len(f.prefix):]
		if rel < string(start) || (end == nil && rel != string(start)) || (end != nil && rel >= string(end)) {
			continue
		}
		if ver, ok := f.at(k, rev); ok {
			out = append(out, &KeyValue{Key: []byte(rel), Value: append([]byte(nil), ver.value...), ModRevision: ver.rev, LeaseID: ver.lease})
		}
	}
	sort.Slice(out, func(i, j int) bool { return string(out[i].Key) < string(out[j].Key) })
	return out, int64(len(out)), rev, nil
}

// TestTenantTransferStore_ExportImportThroughDatabaseViews puts pairs
// through each database's data-plane view, exports, imports into a fresh
// tenant on another node, and reads them back through that node's views,
// for a prefix-isolated and a raft-isolated tenant on either side. The
// databases' own backends hold none of the data, as on a real node; a
// pair seeded only there is not exported.
func TestTenantTransferStore_ExportImportThroughDatabaseViews(t *testing.T) {
	for _, tc := range []struct {
		name     string
		src, dst tenant.IsolationType
	}{
		{name: "prefix to raft", src: tenant.IsolationPrefix, dst: tenant.IsolationRaft},
		{name: "raft to prefix", src: tenant.IsolationRaft, dst: tenant.IsolationPrefix},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			orders := map[string]string{"o/1": "widget", "o/2": "gadget", "o/\x00bin": "\x00\xff"}
			users := map[string]string{"u/alice": "admin"}

			srcViews := newFakeDatabaseViews()
			srcViews.raft["acme"] = tc.src == tenant.IsolationRaft
			srcMgr := newTransferManager(t)
			seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"backend-only": "not served"})
			seedTransferDatabase(t, srcMgr, "acme", "users", nil)
			seedTransferDatabase(t, srcMgr, "other", "orders", nil)
			putThroughView(t, srcViews, "acme", "orders", orders)
			putThroughView(t, srcViews, "acme", "users", users)
			putThroughView(t, srcViews, "other", "orders", map[string]string{"o/1": "not acme's"})

			srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tc.src})
			exporter := newTenantExportService(t)
			srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
			SetTenantTransferStore(exporter, srcStore, srcStore)
			SetTenantTransferViews(exporter, srcViews)
			exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE3)})
			if err != nil {
				t.Fatalf("ExportTenantBundle: %v", err)
			}

			dstViews := newFakeDatabaseViews()
			dstViews.raft["acme"] = tc.dst == tenant.IsolationRaft
			dstMgr := newTransferManager(t)
			dstTenants := undoingTransferTenants{newFakeTransferTenants()}
			importer := newTenantExportService(t)
			provisioned := &recordingProvisioner{mgr: dstMgr}
			dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), fakeTransferOnboarding(dstTenants),
				WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
			dstStore.SetDatabaseViews(dstViews)
			SetTenantTransferStore(importer, dstStore, dstStore)
			if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tc.dst, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: tc.dst != tenant.IsolationPrefix}}); err != nil {
				t.Fatalf("ImportTenantBundle: %v", err)
			}

			if got := readThroughView(t, dstViews, "acme", "orders"); !equalStringMaps(got, orders) {
				t.Fatalf("orders = %v, want %v", got, orders)
			}
			if got := readThroughView(t, dstViews, "acme", "users"); !equalStringMaps(got, users) {
				t.Fatalf("users = %v, want %v", got, users)
			}
			if got := readTransferDatabase(t, dstMgr, "acme", "orders"); len(got) != 0 {
				t.Fatalf("the import wrote the backend, not the view: %v", got)
			}
			sort.Strings(provisioned.created)
			if got := provisioned.created; len(got) != 2 || got[0] != "orders" || got[1] != "users" {
				t.Fatalf("databases created through the provisioner = %v, want [orders users]", got)
			}
		})
	}
}

func putThroughView(t *testing.T, views *fakeDatabaseViews, tenantID, db string, kvs map[string]string) {
	t.Helper()
	view, err := views.MVCCService(tenantID, db)
	if err != nil {
		t.Fatalf("MVCCService(%s, %s): %v", tenantID, db, err)
	}
	for k, v := range kvs {
		if err := view.Put(context.Background(), k, []byte(v)); err != nil {
			t.Fatalf("put %s: %v", k, err)
		}
	}
}

func readThroughView(t *testing.T, views *fakeDatabaseViews, tenantID, db string) map[string]string {
	t.Helper()
	view, err := views.MVCCService(tenantID, db)
	if err != nil {
		t.Fatalf("MVCCService(%s, %s): %v", tenantID, db, err)
	}
	keys, err := view.ListAll(context.Background(), "")
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	got := make(map[string]string, len(keys))
	for _, k := range keys {
		v, err := view.Get(context.Background(), k)
		if err != nil {
			t.Fatalf("get %s: %v", k, err)
		}
		got[k] = string(v)
	}
	return got
}

// recordingProvisioner is a TenantDatabaseProvisioner over a manager that
// records what it created and dropped.
type recordingProvisioner struct {
	mgr     *database.Manager
	created []string
	dropped []string
}

func (p *recordingProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if _, err := p.mgr.CreateForTenant(ctx, cfg); err != nil {
		return nil, err
	}
	p.created = append(p.created, cfg.Name)
	return &database.DatabaseInfo{}, nil
}

func (p *recordingProvisioner) DropForTenant(ctx context.Context, name string) error {
	if err := p.mgr.DropForTenant(ctx, name); err != nil {
		return err
	}
	p.dropped = append(p.dropped, name)
	return nil
}

// TestTenantTransferStore_DropImportedDatabasesDropsThroughProvisioner
// drops only the named databases, through the provisioner that created
// them; the tenant's other databases stay.
func TestTenantTransferStore_DropImportedDatabasesDropsThroughProvisioner(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	provisioned := &recordingProvisioner{mgr: mgr}
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr), fakeTransferOnboarding(tenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	seedTransferDatabase(t, mgr, "acme", "keep", map[string]string{"k": "v"})
	snapshot, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory}, nil)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snapshot); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	if err := store.DropImportedDatabases(ctx, "acme", []string{"orders"}); err != nil {
		t.Fatalf("DropImportedDatabases: %v", err)
	}
	if len(provisioned.dropped) != 1 || provisioned.dropped[0] != "orders" {
		t.Fatalf("dropped through the provisioner = %v, want [orders]", provisioned.dropped)
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 1 || names[0] != "keep" {
		t.Fatalf("databases of acme = %v, want [keep]", names)
	}
}

// TestTenantTransferStore_FailedRestoreUndoesCreate fails the restore run
// inside the create: the create is undone, never deleted, so the same id
// can be imported again.
func TestTenantTransferStore_FailedRestoreUndoesCreate(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	fake := newFakeTransferTenants()
	tenants := undoingTransferTenants{fake}
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr), fakeTransferOnboarding(tenants))
	boom := errors.New("restore failed")
	_, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"},
		func(context.Context) error { return boom })
	if !errors.Is(err, boom) {
		t.Fatalf("CreateImportedTenant = %v, want the restore failure", err)
	}
	if _, err := fake.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if len(fake.undone) != 1 || len(fake.deleted) != 0 {
		t.Fatalf("undone=%v deleted=%v, want the create undone", fake.undone, fake.deleted)
	}
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("second CreateImportedTenant: %v", err)
	}
}

// TestTenantTransferStore_FailedRestoreDropsItsDatabase fails a restore
// after it created its database: the restore drops that database itself.
func TestTenantTransferStore_FailedRestoreDropsItsDatabase(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(), withBackendViews(mgr))
	snap, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Leases: map[int64]int64{7: 60}},
		[]tenantDatabasePair{{Key: []byte("k"), Value: []byte("v"), Lease: 7}})
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	// The backend view has no MVCC state machine, so the leased pair is
	// refused after the database was created.
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); err == nil {
		t.Fatal("RestoreTenantDatabase of a leased pair without an MVCC view succeeded")
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// errTransferAdminRefused is what refusingAdminUsers answers CreateUser with.
var errTransferAdminRefused = errors.New("admin account refused")

// refusingAdminUsers refuses every CreateUser: the first-admin binder of a
// create over it fails.
type refusingAdminUsers struct{ user.UserServicer }

func (refusingAdminUsers) CreateUser(context.Context, *user.CreateUserRequest) (*user.User, error) {
	return nil, errTransferAdminRefused
}

// importTransferFixture exports acme (two databases) from a source store
// and returns the bundle and an importer whose store creates tenants
// through a real tenant-create service over deps.
func importTransferFixture(t *testing.T, deps TenantOnboardingDeps) ([]byte, *BackupService, *database.Manager) {
	t.Helper()
	// The tenant-undo feature is active on a one-node roster, so an undone
	// create leaves the id free to be created again: an import refuses a
	// target whose undo would retire it.
	undo := deps.Tenants.(tenant.UndoWiring)
	undo.SetTenantUndoGate(func() error { return nil })
	undo.SetUndoCleanupRoster("node-1", func(context.Context) ([]string, error) { return []string{"node-1"}, nil })
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	seedTransferDatabase(t, srcMgr, "acme", "users", map[string]string{"u/alice": "admin"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE2)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	onboarding := NewTenantOnboardingService(deps)
	dstMgr := newTransferManager(t)
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return onboarding }))
	SetTenantTransferStore(importer, dstStore, dstStore)
	return exported.Bundle, importer, dstMgr
}

// TestTenantTransferStore_ImportBindsFirstAdmin imports a tenant through
// the tenant-create service: the import's first admin is bound, with the
// certificate a create answers, and the tenant is active with its data.
func TestTenantTransferStore_ImportBindsFirstAdmin(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}

	imported, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{
		Bundle:    bundle,
		Isolation: tenant.IsolationPrefix,
		// The request's id, name and rung are the import's, not these.
		FirstAdmin: &OnboardTenantRequest{ID: "other", Name: "Other", IsolationType: tenant.IsolationRaft, AdminUsername: "admin", AdminCSRPEM: csrPEM},
	})
	if err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if imported.Admin == nil || imported.Admin.Username != "admin" || imported.Admin.UserID == 0 || len(imported.Admin.CertPEM) == 0 {
		t.Fatalf("imported admin = %+v, want admin bound with a certificate", imported.Admin)
	}
	info, err := deps.Tenants.GetTenant(ctx, "acme")
	if err != nil || info.Name != "Acme" || info.IsolationType != tenant.IsolationPrefix || info.Status != tenant.StatusActive {
		t.Fatalf("imported tenant = %+v (%v), want Acme on prefix, active", info, err)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "other"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("the request's own id was created (err=%v)", err)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "orders"); got["o/1"] != "widget" {
		t.Fatalf("orders = %v, want the bundle's pair", got)
	}
}

// TestTenantTransferStore_ImportRefusesNoFirstAdmin refuses an import that
// names no first admin, as a create that names none is, and writes nothing.
func TestTenantTransferStore_ImportRefusesNoFirstAdmin(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	for _, admin := range []*OnboardTenantRequest{nil, {}} {
		_, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: admin})
		var field *TenantOnboardingFieldError
		if !errors.As(err, &field) || field.Field != "admin_username" {
			t.Fatalf("import with first admin %+v: err = %v, want the create's admin_username refusal", admin, err)
		}
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// TestTenantTransferStore_ImportAdminBindFails imports through a create
// whose first-admin binder fails: the import fails with the binder's cause
// and leaves no tenant and no database behind.
func TestTenantTransferStore_ImportAdminBindFails(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	users := deps.Users
	deps.Users = refusingAdminUsers{users}
	bundle, importer, dstMgr := importTransferFixture(t, deps)
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	opts := ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM}}

	if _, err := importer.ImportTenantBundle(ctx, opts); !errors.Is(err, errTransferAdminRefused) {
		t.Fatalf("ImportTenantBundle err = %v, want the binder's cause", err)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}
}

// TestTenantTransferStore_ListRefusesUnknownTenant refuses to export a
// tenant the tenant service does not know.
func TestTenantTransferStore_ListRefusesUnknownTenant(t *testing.T) {
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants())
	if _, err := store.ListTenantDatabases(context.Background(), "ghost"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("ListTenantDatabases(ghost) err = %v, want ErrTenantNotFound", err)
	}
}

// TestTenantTransfer_NotConfigured refuses both verbs on a service with
// no store installed.
func TestTenantTransfer_NotConfigured(t *testing.T) {
	svc := newTenantExportService(t)
	var notConfigured *TenantTransferNotConfiguredError
	if _, err := svc.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: "k"}); !errors.As(err, &notConfigured) {
		t.Fatalf("ExportTenantBundle err = %v, want *TenantTransferNotConfiguredError", err)
	}
	if _, err := svc.ImportTenantBundle(context.Background(), ImportTenantOptions{Isolation: tenant.IsolationPrefix}); !errors.As(err, &notConfigured) {
		t.Fatalf("ImportTenantBundle err = %v, want *TenantTransferNotConfiguredError", err)
	}
}

// TestTenantDatabaseSnapshot_Codec round-trips a snapshot and refuses a
// malformed one.
func TestTenantDatabaseSnapshot_Codec(t *testing.T) {
	cfg := tenantDatabaseSnapshotConfig{Backend: database.BackendMemory, Mode: database.DatabaseMode("kv"), StorageCodec: "raw", Leases: map[int64]int64{7: 30}}
	kvs := []tenantDatabasePair{{Key: []byte("a"), Value: []byte("1"), Lease: 7}, {Key: []byte("b"), Value: nil}}
	data, err := encodeTenantDatabaseSnapshot(cfg, kvs)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	gotCfg, gotKVs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if gotCfg.Backend != cfg.Backend || gotCfg.StorageCodec != cfg.StorageCodec || gotCfg.Leases[7] != 30 || len(gotKVs) != 2 ||
		!bytes.Equal(gotKVs[0].Key, []byte("a")) || !bytes.Equal(gotKVs[0].Value, []byte("1")) || gotKVs[0].Lease != 7 || gotKVs[1].Lease != 0 || len(gotKVs[1].Value) != 0 {
		t.Fatalf("decode = %+v %+v, want %+v %+v", gotCfg, gotKVs, cfg, kvs)
	}
	bad := map[string][]byte{
		"empty":         nil,
		"wrong version": append([]byte{9}, data[1:]...),
		"version 1":     append([]byte{1}, data[1:]...),
		"lease not carried": func() []byte {
			b, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{}, []tenantDatabasePair{{Key: []byte("a"), Lease: 7}})
			if err != nil {
				t.Fatal(err)
			}
			return b
		}(),
		"truncated": data[:len(data)-1],
		"trailing":  append(append([]byte(nil), data...), 0),
	}
	for name, b := range bad {
		var snapErr *TenantDatabaseSnapshotError
		if _, _, err := decodeTenantDatabaseSnapshot(b); !errors.As(err, &snapErr) {
			t.Fatalf("%s: err = %v, want *TenantDatabaseSnapshotError", name, err)
		}
	}
}

// TestTenantTransferStore_RefusesRemoteDatabase refuses, at export, a
// database that proxies to a remote server: the bundle carries no
// connection, so the destination could not create it.
func TestTenantTransferStore_RefusesRemoteDatabase(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{
		TenantID: "acme", Name: "proxied", Backend: database.BackendMemory, Mode: database.ModeRemote,
		Connection: &database.DatabaseConnectionConfig{Transport: "grpc", Address: "db.example:7443"},
	}); err != nil {
		t.Fatalf("create remote database: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	exporter := newTenantExportService(t)
	SetTenantTransferStore(exporter, store, store)

	_, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE5)})
	var remote *TenantDatabaseRemoteError
	if !errors.As(err, &remote) || remote.TenantID != "acme" || remote.Database != "proxied" {
		t.Fatalf("ExportTenantBundle = %v, want a TenantDatabaseRemoteError for acme/proxied", err)
	}
}

// dedicatedWALSnapshot exports acme/orders, created with a dedicated WAL.
func dedicatedWALSnapshot(t *testing.T) []byte {
	t.Helper()
	mgr := newTransferManager(t)
	if _, err := mgr.Create(database.DatabaseConfig{TenantID: "acme", Name: "orders", Backend: database.BackendMemory, DedicatedWAL: true}); err != nil {
		t.Fatalf("create: %v", err)
	}
	tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationRaft})
	store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
	snap, err := store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	cfg, _, err := decodeTenantDatabaseSnapshot(snap)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !cfg.DedicatedWAL {
		t.Fatal("the snapshot dropped the database's dedicated WAL")
	}
	return snap
}

// clearingProvisioner creates a database but reports it without the
// dedicated WAL asked for, as a destination that cannot place one does.
type clearingProvisioner struct{ recordingProvisioner }

func (p *clearingProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if _, err := p.recordingProvisioner.CreateForTenant(ctx, cfg); err != nil {
		return nil, err
	}
	return &database.DatabaseInfo{Name: cfg.Name, DedicatedWAL: false}, nil
}

// TestTenantTransferStore_DedicatedWAL carries a database's dedicated WAL
// through the snapshot, restores it on a destination that honours it, and
// refuses one that cannot: a tenant off the raft rung, or a provisioner
// that clears the flag (whose database is dropped again).
func TestTenantTransferStore_DedicatedWAL(t *testing.T) {
	ctx := context.Background()
	snap := dedicatedWALSnapshot(t)

	t.Run("raft destination", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft})
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
		if err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap); err != nil {
			t.Fatalf("RestoreTenantDatabase: %v", err)
		}
		db, err := mgr.GetOwned("orders", "acme")
		if err != nil || !db.Config().DedicatedWAL {
			t.Fatalf("restored database = %v (%v), want a dedicated WAL", db, err)
		}
	})

	t.Run("barrier destination", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationBarrier})
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr))
		err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
		var wal *TenantDatabaseDedicatedWALError
		if !errors.As(err, &wal) || wal.Database != "orders" {
			t.Fatalf("RestoreTenantDatabase = %v, want a TenantDatabaseDedicatedWALError", err)
		}
		if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
			t.Fatalf("a refused restore created %v", names)
		}
	})

	t.Run("flag cleared", func(t *testing.T) {
		mgr := newTransferManager(t)
		tenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", IsolationType: tenant.IsolationRaft})
		prov := &clearingProvisioner{recordingProvisioner{mgr: mgr}}
		store := NewTenantTransferStore(mgr, tenants, withBackendViews(mgr),
			WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
		err := store.RestoreTenantDatabase(ctx, "acme", "orders", snap)
		var wal *TenantDatabaseDedicatedWALError
		if !errors.As(err, &wal) {
			t.Fatalf("RestoreTenantDatabase = %v, want a TenantDatabaseDedicatedWALError", err)
		}
		if len(prov.dropped) != 1 || prov.dropped[0] != "orders" {
			t.Fatalf("dropped = %v, want the database without its dedicated WAL dropped", prov.dropped)
		}
	})
}

// exportAcmeViews exports tenant acme from a store over srcViews, whose
// catalog holds the databases named in catalogued.
func exportAcmeViews(t *testing.T, srcViews TenantDatabaseViews, catalogued ...string) (*TenantExportResult, error) {
	t.Helper()
	srcMgr := newTransferManager(t)
	for _, name := range catalogued {
		seedTransferDatabase(t, srcMgr, "acme", name, nil)
	}
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	SetTenantTransferViews(exporter, srcViews)
	return exporter.ExportTenantBundle(context.Background(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE4)})
}

// TestTenantTransferStore_DefaultDatabaseRoundTrip proves the tenant's
// default database, which a client writes by naming no database and which
// has no catalog record, is exported and imported with the catalogued
// ones, and that the import creates no catalog record for it.
func TestTenantTransferStore_DefaultDatabaseRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcViews := newFakeDatabaseViews()
	defaults := map[string]string{"settings/theme": "dark", "k": "v"}
	orders := map[string]string{"o/1": "widget"}
	putThroughView(t, srcViews, "acme", "", defaults)
	putThroughView(t, srcViews, "acme", "orders", orders)
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 2 || got[0] != "orders" || got[1] != tenant.DefaultDatabase {
		t.Fatalf("exported databases = %v, want [orders %s]", got, tenant.DefaultDatabase)
	}

	dstViews := newFakeDatabaseViews()
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}}); err != nil {
		t.Fatalf("ImportTenantBundle: %v", err)
	}
	if got := readThroughView(t, dstViews, "acme", ""); !equalStringMaps(got, defaults) {
		t.Fatalf("default database = %v, want %v", got, defaults)
	}
	if got := readThroughView(t, dstViews, "acme", "orders"); !equalStringMaps(got, orders) {
		t.Fatalf("orders = %v, want %v", got, orders)
	}
	if got := provisioned.created; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("databases created = %v, want [orders]", got)
	}
}

// TestTenantTransferStore_EmptyDefaultDatabaseNotExported proves a tenant
// that never wrote its default database exports only its catalogued ones.
func TestTenantTransferStore_EmptyDefaultDatabaseNotExported(t *testing.T) {
	srcViews := newFakeDatabaseViews()
	putThroughView(t, srcViews, "acme", "orders", map[string]string{"o/1": "widget"})
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}
	if got := exported.Databases; len(got) != 1 || got[0] != "orders" {
		t.Fatalf("exported databases = %v, want [orders]", got)
	}
}

// TestTenantTransferStore_DefaultDatabaseRefusedOnRaft proves a bundle
// carrying the tenant's default database is refused on the raft rung,
// where every database is its own shard and none is placed under the
// default's empty name, and that the refusal leaves no tenant behind.
func TestTenantTransferStore_DefaultDatabaseRefusedOnRaft(t *testing.T) {
	ctx := context.Background()
	srcViews := newFakeDatabaseViews()
	putThroughView(t, srcViews, "acme", "", map[string]string{"k": "v"})
	putThroughView(t, srcViews, "acme", "orders", map[string]string{"o/1": "widget"})
	exported, err := exportAcmeViews(t, srcViews, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	dstViews := newFakeDatabaseViews()
	dstViews.raft["acme"] = true
	dstMgr := newTransferManager(t)
	dstTenants := undoingTransferTenants{newFakeTransferTenants()}
	importer := newTenantExportService(t)
	provisioned := &recordingProvisioner{mgr: dstMgr}
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, fakeTransferOnboarding(dstTenants),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return provisioned }))
	dstStore.SetDatabaseViews(dstViews)
	SetTenantTransferStore(importer, dstStore, dstStore)
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationRaft, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}})
	var refused *TenantDatabaseDefaultUnsupportedError
	if !errors.As(err, &refused) {
		t.Fatalf("ImportTenantBundle err = %v, want *TenantDatabaseDefaultUnsupportedError", err)
	}
	if _, err := dstTenants.GetTenant(ctx, "acme"); err == nil {
		t.Fatal("the refused import left tenant acme behind")
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("the refused import left databases %v behind", names)
	}
}

// engineContentViews adds index, time-series, vector and verifiable-log
// engines to the fake views, holding the named indexes and metrics, the
// vector namespaces and the logs for every database. A nil metrics,
// namespaces or logs is an engine the node does not serve.
type engineContentViews struct {
	*fakeDatabaseViews
	indexes    []string
	metrics    []string
	namespaces []string
	logs       []vlog.LogID
}

func (v engineContentViews) IndexService(string, string) (IndexServicer, error) {
	return listedIndexes{names: v.indexes}, nil
}

func (v engineContentViews) TimeSeriesService(string, string) (TimeSeriesServicer, error) {
	if v.metrics == nil {
		return nil, &CapabilityUnsupportedError{Message: "timeseries: not implemented on this server"}
	}
	return listedMetrics{names: v.metrics}, nil
}

func (v engineContentViews) VectorService(string, string) (VectorServicer, error) {
	if v.namespaces == nil {
		return nil, &CapabilityUnsupportedError{Message: "vector: not implemented on this server"}
	}
	return listedNamespaces{names: v.namespaces}, nil
}

func (v engineContentViews) LogService(string, string) (LogService, error) {
	if v.logs == nil {
		return nil, &CapabilityUnsupportedError{Message: "verifiable logs: not implemented on this server"}
	}
	return listedLogs{ids: v.logs}, nil
}

type listedNamespaces struct {
	VectorServicer
	names []string
}

func (l listedNamespaces) ListNamespaces(context.Context, *ListNamespacesRequest) (*ListNamespacesResponse, error) {
	resp := &ListNamespacesResponse{TotalCount: len(l.names)}
	for _, name := range l.names {
		resp.Namespaces = append(resp.Namespaces, &NamespaceInfo{Namespace: name})
	}
	return resp, nil
}

type listedLogs struct {
	LogService
	ids []vlog.LogID
}

func (l listedLogs) ListLogs(context.Context, *ListLogsRequest) (*ListLogsResponse, error) {
	return &ListLogsResponse{Logs: l.ids}, nil
}

type listedIndexes struct {
	IndexServicer
	names []string
}

func (l listedIndexes) ListIndexes(context.Context) ([]string, error) { return l.names, nil }

type listedMetrics struct {
	TimeSeriesServicer
	names []string
}

func (l listedMetrics) ListMetricsWithConsistency(context.Context, string, int, consistency.ReadOptions) ([]string, error) {
	return l.names, nil
}

// TestTenantTransferStore_RefusesEngineContent proves a database holding
// secondary indexes or time-series points, which live outside the
// namespace a snapshot reads, is refused with a typed error before any
// bundle is made, and that engines holding nothing, or not served, let
// the export through.
func TestTenantTransferStore_RefusesEngineContent(t *testing.T) {
	for _, tc := range []struct {
		name             string
		indexes, metrics []string
		refused          string
	}{
		{name: "index", indexes: []string{"by_email"}, refused: "secondary indexes"},
		{name: "time series", metrics: []string{"cpu"}, refused: "time-series points"},
		{name: "empty engines", metrics: []string{}},
		{name: "no time series engine"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := newFakeDatabaseViews()
			putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
			res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, indexes: tc.indexes, metrics: tc.metrics}, "orders")
			if tc.refused == "" {
				if err != nil {
					t.Fatalf("ExportTenantBundle: %v", err)
				}
				return
			}
			var refused *TenantDatabaseEngineContentError
			if !errors.As(err, &refused) || refused.Content != tc.refused || refused.Database != "orders" {
				t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for %s", err, tc.refused)
			}
			if res != nil {
				t.Fatal("a refused export returned a bundle")
			}
		})
	}
}


// TestTenantTransferStore_RefusesVectors proves a database holding one
// vector namespace, which lives outside the namespace a snapshot reads, is
// refused with a typed error before any bundle is made, and that a vector
// engine holding no namespace lets the export through.
func TestTenantTransferStore_RefusesVectors(t *testing.T) {
	views := newFakeDatabaseViews()
	putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
	res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, namespaces: []string{"embeddings"}}, "orders")
	var refused *TenantDatabaseEngineContentError
	if !errors.As(err, &refused) || refused.Content != "vectors" || refused.Database != "orders" {
		t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for vectors", err)
	}
	if res != nil {
		t.Fatal("a refused export returned a bundle")
	}
	if _, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, namespaces: []string{}}, "orders"); err != nil {
		t.Fatalf("ExportTenantBundle with an empty vector engine: %v", err)
	}
}

// TestTenantTransferStore_RefusesVerifiableLogs proves a database holding
// a verifiable log, which lives outside the namespace a snapshot reads, is
// refused with a typed error, a client log named like the audit log
// included, and that a log engine holding none lets the export through.
func TestTenantTransferStore_RefusesVerifiableLogs(t *testing.T) {
	for _, tc := range []struct {
		name string
		logs []vlog.LogID
	}{
		{name: "client log", logs: []vlog.LogID{{TenantID: "acme", Database: "orders", Log: "receipts"}}},
		{name: "client log named audit", logs: []vlog.LogID{{TenantID: "acme", Database: "orders", Log: vlog.AuditLog}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			views := newFakeDatabaseViews()
			putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
			res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, logs: tc.logs}, "orders")
			var refused *TenantDatabaseEngineContentError
			if !errors.As(err, &refused) || refused.Content != "verifiable logs" || refused.Database != "orders" {
				t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for verifiable logs", err)
			}
			if res != nil {
				t.Fatal("a refused export returned a bundle")
			}
		})
	}
	views := newFakeDatabaseViews()
	putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
	if _, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, logs: []vlog.LogID{}}, "orders"); err != nil {
		t.Fatalf("ExportTenantBundle with an empty log engine: %v", err)
	}
}

// TestTenantTransferStore_AuditLogIsNotLogContent proves the tenant's
// audit log, which the node writes of the tenant, does not count as
// verifiable-log content: an export of a tenant holding only it succeeds.
func TestTenantTransferStore_AuditLogIsNotLogContent(t *testing.T) {
	views := newFakeDatabaseViews()
	putThroughView(t, views, "acme", "orders", map[string]string{"o/1": "widget"})
	audit := []vlog.LogID{vlog.AuditLogID("acme")}
	res, err := exportAcmeViews(t, engineContentViews{fakeDatabaseViews: views, logs: audit}, "orders")
	if err != nil {
		t.Fatalf("ExportTenantBundle of a tenant holding only its audit log: %v", err)
	}
	if res == nil {
		t.Fatal("ExportTenantBundle returned no bundle")
	}
}

// TestTenantTransferStore_DefaultDatabaseEngineContentListed proves the
// implicit default database is listed when it holds one time-series point
// and no key, so the tenant's export is refused rather than reported as a
// success that drops the database whole.
func TestTenantTransferStore_DefaultDatabaseEngineContentListed(t *testing.T) {
	ctx := context.Background()
	views := engineContentViews{fakeDatabaseViews: newFakeDatabaseViews(), metrics: []string{"cpu"}}
	store := NewTenantTransferStore(newTransferManager(t), newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	store.SetDatabaseViews(views)
	names, err := store.ListTenantDatabases(ctx, "acme")
	if err != nil {
		t.Fatalf("ListTenantDatabases: %v", err)
	}
	if !slices.Equal(names, []string{tenant.DefaultDatabase}) {
		t.Fatalf("ListTenantDatabases = %v, want [%s]", names, tenant.DefaultDatabase)
	}
	res, err := exportAcmeViews(t, views)
	var refused *TenantDatabaseEngineContentError
	if !errors.As(err, &refused) || refused.Content != "time-series points" || refused.Database != tenant.DefaultDatabase {
		t.Fatalf("ExportTenantBundle = %v, want *TenantDatabaseEngineContentError for the default database's time-series points", err)
	}
	if res != nil {
		t.Fatal("a refused export returned a bundle")
	}
}

// importAdminRequest names an imported tenant's first admin by a fresh CSR.
func importAdminRequest(t *testing.T) *OnboardTenantRequest {
	t.Helper()
	_, csrPEM, err := certtest.NewCSR("imported-admin")
	if err != nil {
		t.Fatal(err)
	}
	return &OnboardTenantRequest{AdminUsername: "admin", AdminCSRPEM: csrPEM}
}

var errInjectedCreate = errors.New("injected database create failure")

// failOnceProvisioner creates through the manager, records the importing
// tenant's status at each create, and fails the first create of failOn.
type failOnceProvisioner struct {
	recordingProvisioner
	tenants  TenantTransferTenants
	failOn   string
	failed   bool
	statuses []tenant.Status
}

func (p *failOnceProvisioner) CreateForTenant(ctx context.Context, cfg database.DatabaseConfig) (*database.DatabaseInfo, error) {
	if info, err := p.tenants.GetTenant(ctx, "acme"); err == nil {
		p.statuses = append(p.statuses, info.Status)
	}
	if cfg.Name == p.failOn && !p.failed {
		p.failed = true
		return nil, errInjectedCreate
	}
	return p.recordingProvisioner.CreateForTenant(ctx, cfg)
}

// TestTenantTransferStore_FailedImportRetries fails an import's second
// database restore: the tenant stayed provisioning while its databases
// were written, the rollback drops only the database the import created
// and undoes the tenant create, and the same bundle then imports.
func TestTenantTransferStore_FailedImportRetries(t *testing.T) {
	ctx := context.Background()
	deps := newOnboardingDeps(t)
	bundle, _, _ := importTransferFixture(t, deps)

	dstMgr := newTransferManager(t)
	prov := &failOnceProvisioner{recordingProvisioner: recordingProvisioner{mgr: dstMgr}, tenants: deps.Tenants, failOn: "users"}
	onboarding := NewTenantOnboardingService(deps)
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, deps.Tenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer { return onboarding }),
		WithTenantDatabaseProvisioner(func() TenantDatabaseProvisioner { return prov }))
	SetTenantTransferStore(importer, dstStore, dstStore)
	opts := ImportTenantOptions{Bundle: bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: importAdminRequest(t)}

	_, err := importer.ImportTenantBundle(ctx, opts)
	if !errors.Is(err, errInjectedCreate) {
		t.Fatalf("ImportTenantBundle = %v, want the injected create failure", err)
	}
	var importErr *TenantImportError
	if !errors.As(err, &importErr) || importErr.Database != "users" {
		t.Fatalf("ImportTenantBundle = %v, want a TenantImportError naming users", err)
	}
	for i, st := range prov.statuses {
		if st != tenant.StatusProvisioning {
			t.Fatalf("restore %d saw the tenant %q, want it provisioning until every restore commits", i, st)
		}
	}
	if len(prov.statuses) != 2 {
		t.Fatalf("restores seen = %d, want 2", len(prov.statuses))
	}
	if len(prov.dropped) != 1 || prov.dropped[0] != "orders" {
		t.Fatalf("dropped = %v, want only the database the import created", prov.dropped)
	}
	if _, err := deps.Tenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
		t.Fatalf("tenant left behind (err=%v)", err)
	}
	if names, _ := dstMgr.TenantDatabases(ctx, "acme"); len(names) != 0 {
		t.Fatalf("databases left behind: %v", names)
	}

	opts.FirstAdmin = importAdminRequest(t)
	imported, err := importer.ImportTenantBundle(ctx, opts)
	if err != nil {
		t.Fatalf("second ImportTenantBundle: %v", err)
	}
	if imported.TenantID != "acme" {
		t.Fatalf("imported = %+v", imported)
	}
	info, err := deps.Tenants.GetTenant(ctx, "acme")
	if err != nil || info.Status != tenant.StatusActive {
		t.Fatalf("imported tenant = %+v (%v), want active", info, err)
	}
	names, _ := dstMgr.TenantDatabases(ctx, "acme")
	sort.Strings(names)
	if len(names) != 2 || names[0] != "orders" || names[1] != "users" {
		t.Fatalf("imported databases = %v, want [orders users]", names)
	}
	if got := readTransferDatabase(t, dstMgr, "acme", "users"); got["u/alice"] != "admin" {
		t.Fatalf("users = %v, want the bundle's pair", got)
	}
}

// TestTenantTransferStore_ImportRefusesWithoutUndo refuses an import, before
// any tenant is created, on a tenant service that cannot undo a create: a
// rollback would otherwise have to delete the tenant, which retires its ID.
func TestTenantTransferStore_ImportRefusesWithoutUndo(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE6)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	dstMgr := newTransferManager(t)
	dstTenants := newFakeTransferTenants()
	onboarded := false
	importer := newTenantExportService(t)
	dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr),
		WithTenantImportOnboarding(func() TenantOnboardingServicer {
			return onboardingFunc(func(context.Context, *OnboardTenantRequest) (*OnboardTenantResult, error) {
				onboarded = true
				return nil, errors.New("onboarding must not run")
			})
		}))
	SetTenantTransferStore(importer, dstStore, dstStore)
	_, err = importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: tenant.IsolationPrefix, FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}})
	var undo *TenantImportUndoUnavailableError
	if !errors.As(err, &undo) {
		t.Fatalf("ImportTenantBundle = %v, want a TenantImportUndoUnavailableError", err)
	}
	if onboarded || len(dstTenants.deleted) != 0 {
		t.Fatalf("onboarded=%t deleted=%v, want nothing created and nothing deleted", onboarded, dstTenants.deleted)
	}
}

// TestTenantTransferStore_RefusesSelfManagedDedicatedImport refuses, before
// any tenant is created, an import onto a dedicated rung whose barrier
// would be self-managed: that barrier is created sealed and uninitialised,
// so nothing could be restored into it until its admin initialises it. The
// refusal names the staged import such a tenant needs.
func TestTenantTransferStore_RefusesSelfManagedDedicatedImport(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"o/1": "widget"})
	srcTenants := newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix})
	exporter := newTenantExportService(t)
	srcStore := NewTenantTransferStore(srcMgr, srcTenants, withBackendViews(srcMgr))
	SetTenantTransferStore(exporter, srcStore, srcStore)
	exported, err := exporter.ExportTenantBundle(ctx, ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE7)})
	if err != nil {
		t.Fatalf("ExportTenantBundle: %v", err)
	}

	for _, iso := range []tenant.IsolationType{tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			dstMgr := newTransferManager(t)
			dstTenants := undoingTransferTenants{newFakeTransferTenants()}
			onboarded := 0
			importer := newTenantExportService(t)
			base := fakeTransferOnboarding(dstTenants)
			dstStore := NewTenantTransferStore(dstMgr, dstTenants, withBackendViews(dstMgr), base)
			inner := dstStore.onboarding
			dstStore.onboarding = func() TenantOnboardingServicer {
				return onboardingFunc(func(ctx context.Context, req *OnboardTenantRequest) (*OnboardTenantResult, error) {
					onboarded++
					return inner().OnboardTenant(ctx, req)
				})
			}
			SetTenantTransferStore(importer, dstStore, dstStore)

			_, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: iso,
				FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin"}})
			var selfManaged *TenantImportSelfManagedBarrierError
			if !errors.As(err, &selfManaged) || selfManaged.TenantID != "acme" || selfManaged.Isolation != iso {
				t.Fatalf("ImportTenantBundle = %v, want a TenantImportSelfManagedBarrierError for %s", err, iso)
			}
			if !strings.Contains(err.Error(), "staged import") {
				t.Fatalf("refusal %q does not name the staged import", err)
			}
			if onboarded != 0 {
				t.Fatalf("onboarding ran %d times, want the refusal before any create", onboarded)
			}
			if _, err := dstTenants.GetTenant(ctx, "acme"); !errors.Is(err, tenant.ErrTenantNotFound) {
				t.Fatalf("tenant created (err=%v)", err)
			}

			// With a system-managed barrier the same bundle imports.
			if _, err := importer.ImportTenantBundle(ctx, ImportTenantOptions{Bundle: exported.Bundle, Isolation: iso,
				FirstAdmin: &OnboardTenantRequest{AdminUsername: "admin", BarrierAutoUnseal: true}}); err != nil {
				t.Fatalf("auto-unseal ImportTenantBundle: %v", err)
			}
			if onboarded != 1 {
				t.Fatalf("onboarding ran %d times, want 1", onboarded)
			}
		})
	}
}

// backendViews is a TenantDatabaseViews over each database's own backend
// in a manager, for the store tests that seed and read the backend.
type backendViews struct {
	mgr *database.Manager
}

// MVCCService refuses as a node whose state machine is not MVCC does
// (--sm pebble): the store reads and writes through the KV view instead.
func (v backendViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (v backendViews) LeaseService(string, string) (LeaseServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (v backendViews) KVService(tenantID, db string) (KVServicer, error) {
	if db == "" {
		// The tenant's default database: never written in these tests.
		return &backendView{db: nil}, nil
	}
	d, err := v.mgr.GetOwned(db, tenantID)
	if err != nil {
		return nil, err
	}
	return &backendView{db: d}, nil
}

// withBackendViews installs backendViews over mgr on the store.
func withBackendViews(mgr *database.Manager) TenantTransferStoreOption {
	return func(s *TenantTransferStore) { s.SetDatabaseViews(backendViews{mgr: mgr}) }
}

type backendView struct {
	MVCCKVServicer
	db *database.Database
}

func (b *backendView) Put(ctx context.Context, key string, value []byte) error {
	return b.db.Backend().Put(ctx, []byte(key), value)
}

func (b *backendView) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := b.db.Backend().Get(ctx, []byte(key))
	if err != nil || v == nil {
		return nil, &KeyNotFoundError{Key: key}
	}
	return v, nil
}

func (b *backendView) ListAll(ctx context.Context, prefix string) ([]string, error) {
	if b.db == nil {
		return nil, nil
	}
	kvs, err := b.db.Backend().Range(ctx, []byte{}, nil, 0)
	if err != nil {
		return nil, err
	}
	var keys []string
	for _, kv := range kvs {
		if strings.HasPrefix(string(kv.Key), prefix) {
			keys = append(keys, string(kv.Key))
		}
	}
	sort.Strings(keys)
	return keys, nil
}

func TestTenantTransferStore_RefusesWithoutViews(t *testing.T) {
	ctx := context.Background()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", map[string]string{"k": "v"})
	store := NewTenantTransferStore(mgr, newFakeTransferTenants(&tenant.TenantInfo{ID: "acme", Name: "Acme", IsolationType: tenant.IsolationPrefix}))
	var refused *TenantTransferViewsNotInstalledError
	if _, err := store.SnapshotTenantDatabase(ctx, "acme", "orders"); !errors.As(err, &refused) {
		t.Fatalf("SnapshotTenantDatabase err = %v, want *TenantTransferViewsNotInstalledError", err)
	}
	empty, err := encodeTenantDatabaseSnapshot(tenantDatabaseSnapshotConfig{Backend: database.BackendMemory}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "fresh", empty); !errors.As(err, &refused) {
		t.Fatalf("RestoreTenantDatabase err = %v, want *TenantTransferViewsNotInstalledError", err)
	}
	if names, _ := mgr.TenantDatabases(ctx, "acme"); len(names) != 1 {
		t.Fatalf("a refused restore created a database: %v", names)
	}
}

// vanishingView lists a key its Get then reports missing: a delete
// between the listing and the read.
type vanishingView struct{ backendView }

func (v *vanishingView) ListAll(context.Context, string) ([]string, error) {
	return []string{"a", "gone"}, nil
}

func (v *vanishingView) Get(_ context.Context, key string) ([]byte, error) {
	if key == "gone" {
		return nil, &KeyNotFoundError{Key: key}
	}
	return []byte("1"), nil
}

type vanishingViews struct{}

func (vanishingViews) MVCCService(string, string) (MVCCKVServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (vanishingViews) LeaseService(string, string) (LeaseServicer, error) {
	return nil, &MVCCBackendRequiredError{}
}

func (vanishingViews) KVService(string, string) (KVServicer, error) {
	return &vanishingView{}, nil
}

func TestTenantTransferStore_KeyDeletedDuringSnapshotIsAnError(t *testing.T) {
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(vanishingViews{})
	_, err := store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
	var changed *TenantDatabaseChangedError
	if !errors.As(err, &changed) {
		t.Fatalf("err = %v, want *TenantDatabaseChangedError", err)
	}
}

// snapshotThroughFake reads acme/orders from views after seed puts its
// pairs through the database's view.
func snapshotThroughFake(t *testing.T, views *fakeDatabaseViews, seed func(view *fakeDatabaseView)) ([]byte, error) {
	t.Helper()
	mgr := newTransferManager(t)
	seedTransferDatabase(t, mgr, "acme", "orders", nil)
	store := NewTenantTransferStore(mgr, newFakeTransferTenants())
	store.SetDatabaseViews(views)
	seed(views.view("acme", "orders"))
	return store.SnapshotTenantDatabase(context.Background(), "acme", "orders")
}

// TestTenantTransferStore_SnapshotIsOnePointInTime updates two keys
// together while the snapshot is being read: the snapshot holds both old
// values, never one old and one new.
func TestTenantTransferStore_SnapshotIsOnePointInTime(t *testing.T) {
	ctx := context.Background()
	views := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, views, func(view *fakeDatabaseView) {
		for _, k := range []string{"a", "b"} {
			if err := view.Put(ctx, k, []byte("old")); err != nil {
				t.Fatal(err)
			}
		}
		views.onRevision = func() {
			for _, k := range []string{"a", "b"} {
				if err := view.Put(ctx, k, []byte("new")); err != nil {
					t.Error(err)
				}
			}
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	_, pairs, err := decodeTenantDatabaseSnapshot(data)
	if err != nil {
		t.Fatal(err)
	}
	if len(pairs) != 2 || string(pairs[0].Value) != "old" || string(pairs[1].Value) != "old" {
		t.Fatalf("snapshot = %+v, want both keys at their old value", pairs)
	}
}

// TestTenantTransferStore_SnapshotOfCompactedRevisionFails fails the
// export when its pinned revision is compacted under the read.
func TestTenantTransferStore_SnapshotOfCompactedRevisionFails(t *testing.T) {
	views := newFakeDatabaseViews()
	_, err := snapshotThroughFake(t, views, func(view *fakeDatabaseView) {
		if err := view.Put(context.Background(), "a", []byte("1")); err != nil {
			t.Fatal(err)
		}
		views.onRevision = func() {
			views.mu.Lock()
			views.compacted = views.rev + 1
			views.mu.Unlock()
		}
	})
	var compacted *RevisionCompactedError
	if !errors.As(err, &compacted) {
		t.Fatalf("err = %v, want *RevisionCompactedError", err)
	}
}

// TestTenantTransferStore_ImportedLeasedKeyExpires exports a key attached
// to a lease and imports it: the imported key is attached to a lease with
// the TTL it had left, and is gone once that lease expires. A key with
// no lease is still there.
func TestTenantTransferStore_ImportedLeasedKeyExpires(t *testing.T) {
	ctx := context.Background()
	src := newFakeDatabaseViews()
	data, err := snapshotThroughFake(t, src, func(view *fakeDatabaseView) {
		l, err := fakeLeases{views: src}.Grant(ctx, 45)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := view.PutWithLease(ctx, "session", []byte("s"), l.ID); err != nil {
			t.Fatal(err)
		}
		if err := view.Put(ctx, "durable", []byte("d")); err != nil {
			t.Fatal(err)
		}
	})
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}

	dst := newFakeDatabaseViews()
	dstMgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	store := NewTenantTransferStore(dstMgr, tenants, fakeTransferOnboarding(tenants))
	store.SetDatabaseViews(dst)
	if _, err := store.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := store.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	view := dst.view("acme", "orders")
	kvs, _, _, err := view.Range(ctx, []byte("session"), nil)
	if err != nil || len(kvs) != 1 || kvs[0].LeaseID == 0 {
		t.Fatalf("imported leased key = %+v, %v; want one key attached to a lease", kvs, err)
	}
	if l, err := (fakeLeases{views: dst}).TimeToLive(ctx, kvs[0].LeaseID); err != nil || l.RemainingTTL != 45 {
		t.Fatalf("imported lease = %+v, %v; want 45s remaining", l, err)
	}
	dst.expire(kvs[0].LeaseID)
	if _, err := view.Get(ctx, "session"); err == nil {
		t.Fatal("the imported leased key outlived its lease")
	}
	if v, err := view.Get(ctx, "durable"); err != nil || string(v) != "d" {
		t.Fatalf("unleased key = %q, %v", v, err)
	}
}

// TestTenantTransferStore_KVOnlyViewRoundTrip exports and imports through
// a node whose state machine is not MVCC (--sm pebble): the store reads
// and writes through the KV view.
func TestTenantTransferStore_KVOnlyViewRoundTrip(t *testing.T) {
	ctx := context.Background()
	srcMgr := newTransferManager(t)
	seedTransferDatabase(t, srcMgr, "acme", "orders", map[string]string{"k1": "v1", "k2": "v2"})
	src := NewTenantTransferStore(srcMgr, newFakeTransferTenants(), withBackendViews(srcMgr))
	data, err := src.SnapshotTenantDatabase(ctx, "acme", "orders")
	if err != nil {
		t.Fatalf("SnapshotTenantDatabase: %v", err)
	}
	dstMgr := newTransferManager(t)
	tenants := undoingTransferTenants{newFakeTransferTenants()}
	dst := NewTenantTransferStore(dstMgr, tenants, withBackendViews(dstMgr), fakeTransferOnboarding(tenants))
	if _, err := dst.CreateImportedTenant(ctx, "acme", "Acme", tenant.IsolationPrefix, &OnboardTenantRequest{AdminUsername: "admin"}, nil); err != nil {
		t.Fatalf("CreateImportedTenant: %v", err)
	}
	if err := dst.RestoreTenantDatabase(ctx, "acme", "orders", data); err != nil {
		t.Fatalf("RestoreTenantDatabase: %v", err)
	}
	d, err := dstMgr.GetOwned("orders", "acme")
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"k1": "v1", "k2": "v2"} {
		if v, err := d.Backend().Get(ctx, []byte(k)); err != nil || string(v) != want {
			t.Fatalf("%s = %q, %v; want %q", k, v, err, want)
		}
	}
}
