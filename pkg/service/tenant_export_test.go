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

package service

import (
	"bytes"
	"context"
	"crypto/cipher"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// memTenantSource is an in-memory TenantDatabaseSource that counts every call
// that reaches the tenant's data.
type memTenantSource struct {
	dbs       map[string]map[string][]byte // tenant -> database -> snapshot
	strict    bool
	policyErr error
	listErr   error
	snapErr   error
	twice     bool // list every database twice
	reads     int
}

func (m *memTenantSource) TenantExportStrict(context.Context, string) (bool, error) {
	return m.strict, m.policyErr
}

func (m *memTenantSource) ListTenantDatabases(_ context.Context, tenantID string) ([]string, error) {
	m.reads++
	if m.listErr != nil {
		return nil, m.listErr
	}
	names := make([]string, 0, len(m.dbs[tenantID]))
	for name := range m.dbs[tenantID] {
		names = append(names, name)
		if m.twice {
			names = append(names, name)
		}
	}
	return names, nil
}

func (m *memTenantSource) SnapshotTenantDatabase(_ context.Context, tenantID, database string) ([]byte, error) {
	m.reads++
	if m.snapErr != nil {
		return nil, m.snapErr
	}
	return bytes.Clone(m.dbs[tenantID][database]), nil
}

// keyedTenantSource is a memTenantSource that also resolves the tenant's own
// key-encryption key.
type keyedTenantSource struct {
	*memTenantSource
	provider keywrap.Provider
	keyRef   string
	keyErr   error
}

func (k *keyedTenantSource) tenantExportKey(context.Context, string) (keywrap.Provider, string, error) {
	return k.provider, k.keyRef, k.keyErr
}

// memTenantTarget is an in-memory TenantImportTarget that records every verb
// called on it, in order.
type memTenantTarget struct {
	verbs     []string
	active    bool
	isolation tenant.IsolationType
	name      string
	dbs       map[string][]byte
	admin     TenantAdminCredential
	so        *TenantAdminCredential

	createErr   error // refuse the create before the restore
	activateErr error // fail after a completed restore
	skipRestore bool  // create without running the restore
	swallow     bool  // report success whatever the restore returned
	replaceErr  error // report this in place of the restore's error
	failOn      string
	failErr     error
	onRestore   func()
}

func (m *memTenantTarget) CreateImportedTenant(ctx context.Context, tenantID, name string, iso tenant.IsolationType, _ *OnboardTenantRequest, restore func(context.Context) error) (*OnboardTenantResult, error) {
	m.verbs = append(m.verbs, "create "+tenantID)
	if m.createErr != nil {
		return nil, m.createErr
	}
	m.isolation, m.name, m.dbs = iso, name, map[string][]byte{}
	if !m.skipRestore {
		if err := restore(ctx); err != nil && !m.swallow {
			if m.replaceErr != nil {
				return nil, m.replaceErr
			}
			return nil, err
		}
	}
	if m.activateErr != nil {
		return nil, m.activateErr
	}
	m.active = true
	return &OnboardTenantResult{Admin: m.admin, SO: m.so}, nil
}

func (m *memTenantTarget) RestoreTenantDatabase(_ context.Context, tenantID, database string, data []byte) error {
	m.verbs = append(m.verbs, "restore "+tenantID+"/"+database)
	if m.failOn == database {
		return m.failErr
	}
	m.dbs[database] = bytes.Clone(data)
	if m.onRestore != nil {
		m.onRestore()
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

// newTestTenantBundleSigner returns a new signer of the default, hybrid class.
func newTestTenantBundleSigner(t *testing.T) *TenantBundleSigner {
	t.Helper()
	_, classical, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	postQuantum, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	signer, err := newTenantBundleSigner(classical, postQuantum)
	if err != nil {
		t.Fatalf("newTenantBundleSigner: %v", err)
	}
	return signer
}

// signTenantBundle signs b as it stands with signer.
func signTenantBundle(t *testing.T, signer *TenantBundleSigner, b *TenantBundle) {
	t.Helper()
	b.SignerPublicKey = signer.PublicKey()
	var err error
	if b.Signature, err = signer.sign(buildTenantBundleSignedMessage(b)); err != nil {
		t.Fatalf("sign: %v", err)
	}
}

// newTenantExportService is a deployment that exports with signer and trusts
// it.
func newTenantExportService(t *testing.T, signer *TenantBundleSigner, opts ...BackupServiceOption) *BackupService {
	t.Helper()
	opts = append([]BackupServiceOption{WithTenantBundleSigning(signer, [][]byte{signer.PublicKey()})}, opts...)
	return mustNewBackupService(t, nil, opts...).(*BackupService)
}

func exportAcme(t *testing.T, svc *BackupService, keyRef string) *TenantExportResult {
	t.Helper()
	res, err := svc.ExportTenant(t.Context(), tenantExportFixture(), ExportTenantOptions{
		TenantID: "acme", TenantName: "Acme Corp", Isolation: tenant.IsolationPrefix, KeyRef: keyRef,
	})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	return res
}

// mutateTenantBundle re-encodes data after f changed its decoded form.
func mutateTenantBundle(t *testing.T, data []byte, f func(b *TenantBundle)) []byte {
	t.Helper()
	b, err := DecodeTenantBundle(bytes.Clone(data))
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	f(b)
	return mustEncodeTenantBundle(t, b)
}

func assertAcmeContent(t *testing.T, dst *memTenantTarget) {
	t.Helper()
	want := tenantExportFixture().dbs["acme"]
	if len(dst.dbs) != len(want) {
		t.Fatalf("imported %d databases, want %d", len(dst.dbs), len(want))
	}
	for name, data := range want {
		if !bytes.Equal(dst.dbs[name], data) {
			t.Fatalf("database %s = %q, want %q", name, dst.dbs[name], data)
		}
	}
}

func TestTenantExportImport_EqualContentOnEveryRung(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC1)
	exporter := newTestTenantBundleSigner(t)
	res := exportAcme(t, newTenantExportService(t, exporter), keyRef)
	wantNames := []string{"metrics", "orders", "users"}
	if !slices.Equal(res.Databases, wantNames) {
		t.Fatalf("exported databases = %v, want %v", res.Databases, wantNames)
	}
	// The importing deployment holds the key-encryption key and trusts the
	// exporter's public key; it has no signing key of its own.
	importer := mustNewBackupService(t, nil, WithTenantBundleSigning(nil, [][]byte{exporter.PublicKey()})).(*BackupService)
	for _, iso := range []tenant.IsolationType{tenant.IsolationPrefix, tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft} {
		t.Run(string(iso), func(t *testing.T) {
			so := &TenantAdminCredential{Username: "officer"}
			dst := &memTenantTarget{admin: TenantAdminCredential{Username: "root"}, so: so}
			got, err := importer.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: iso})
			if err != nil {
				t.Fatalf("ImportTenant: %v", err)
			}
			if got.TenantID != "acme" || got.Isolation != iso || got.BundleID != res.BundleID || !slices.Equal(got.Databases, wantNames) {
				t.Fatalf("result = %+v", got)
			}
			if got.Admin == nil || got.Admin.Username != "root" || got.SO != so {
				t.Fatalf("result admin = %+v, SO = %+v, want the target's", got.Admin, got.SO)
			}
			if !dst.active || dst.isolation != iso || dst.name != "Acme Corp" {
				t.Fatalf("tenant active=%v on %q named %q, want active on %q named Acme Corp", dst.active, dst.isolation, dst.name, iso)
			}
			assertAcmeContent(t, dst)
		})
	}
}

func TestTenantExportImport_EmptyTenantRoundTrips(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC2)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	res, err := svc.ExportTenant(t.Context(), &memTenantSource{}, ExportTenantOptions{TenantID: "empty", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	dst := &memTenantTarget{}
	got, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationRaft})
	if err != nil {
		t.Fatalf("ImportTenant: %v", err)
	}
	if !dst.active || len(dst.dbs) != 0 || got.Admin != nil {
		t.Fatalf("empty tenant import: active=%v databases=%d admin=%v", dst.active, len(dst.dbs), got.Admin)
	}
}

// recordingWrapProvider keeps a copy of every data key it wraps.
type recordingWrapProvider struct {
	*keywrap.SoftwareProvider
	deks [][]byte
}

func (p *recordingWrapProvider) ProviderID() string { return "recording" }

func (p *recordingWrapProvider) KeyWrapAlgorithm() string { return dek.Algorithm }

func (p *recordingWrapProvider) Wrap(ctx context.Context, keyRef string, dek []byte) ([]byte, error) {
	p.deks = append(p.deks, bytes.Clone(dek))
	return p.SoftwareProvider.Wrap(ctx, keyRef, dek)
}

// TestTenantExport_BundleHoldsNoPlaintext searches the encoded bundle for the
// data key and for every database's content, raw and in the text encodings a
// field could carry them in.
func TestTenantExport_BundleHoldsNoPlaintext(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD0)
	software, err := keywrap.NewSoftwareProvider(sharedKeyDir)
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	provider := &recordingWrapProvider{SoftwareProvider: software}
	svc := newTenantExportService(t, newTestTenantBundleSigner(t), WithKeyWrapProvider(provider))
	src := tenantExportFixture()
	res, err := svc.ExportTenant(t.Context(), src, ExportTenantOptions{TenantID: "acme", KeyProviderID: "recording", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	if len(provider.deks) != 1 || len(provider.deks[0]) != dekLength {
		t.Fatalf("the provider wrapped %d data keys, want one of %d bytes", len(provider.deks), dekLength)
	}
	secrets := map[string][]byte{"the data key": provider.deks[0]}
	for name, data := range src.dbs["acme"] {
		secrets["database "+name] = data
	}
	for what, secret := range secrets {
		for encoding, form := range map[string][]byte{
			"raw":    secret,
			"hex":    []byte(hex.EncodeToString(secret)),
			"base64": []byte(base64.RawStdEncoding.EncodeToString(secret)),
		} {
			if bytes.Contains(res.Bundle, form) {
				t.Errorf("the bundle holds %s (%s)", what, encoding)
			}
		}
	}
}

// isTenantBundleRefusal reports whether err is one of the typed refusals a
// changed bundle produces.
func isTenantBundleRefusal(err error) bool {
	var (
		malformed *TenantBundleMalformedError
		version   *TenantBundleVersionError
		signature *TenantBundleSignatureError
	)
	return errors.As(err, &malformed) || errors.As(err, &version) || errors.As(err, &signature)
}

func TestTenantImport_RefusesEveryFlippedByteAndWritesNothing(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC3)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	res := exportAcme(t, svc, keyRef)
	bad := bytes.Clone(res.Bundle)
	for i := range bad {
		for _, mask := range []byte{0x01, 0x80, 0xFF} {
			bad[i] ^= mask
			dst := &memTenantTarget{}
			_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: bad, Isolation: tenant.IsolationPrefix})
			bad[i] ^= mask
			var tampered *TenantBundleTamperedError
			if !isTenantBundleRefusal(err) && !errors.As(err, &tampered) {
				t.Fatalf("byte %d ^ %#x: err = %v, want a typed refusal", i, mask, err)
			}
			if len(dst.verbs) != 0 {
				t.Fatalf("byte %d ^ %#x: the target was called: %v", i, mask, dst.verbs)
			}
		}
	}
	// The unchanged bundle still imports, so the refusals were the flips'.
	dst := &memTenantTarget{}
	if _, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: bad, Isolation: tenant.IsolationPrefix}); err != nil {
		t.Fatalf("unchanged bundle: %v", err)
	}
	assertAcmeContent(t, dst)
}

func TestTenantImport_RefusesEveryTruncationAndTrailingBytes(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC4)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	res := exportAcme(t, svc, keyRef)
	refused := func(what string, data []byte) {
		t.Helper()
		dst := &memTenantTarget{}
		_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: data, Isolation: tenant.IsolationPrefix})
		var malformed *TenantBundleMalformedError
		if !errors.As(err, &malformed) {
			t.Fatalf("%s: err = %v, want *TenantBundleMalformedError", what, err)
		}
		if len(dst.verbs) != 0 {
			t.Fatalf("%s: the target was called: %v", what, dst.verbs)
		}
	}
	for n := range res.Bundle {
		refused("truncated", res.Bundle[:n])
	}
	refused("no magic", res.Bundle[len(tenantBundleMagic):])
	refused("one trailing byte", append(bytes.Clone(res.Bundle), 0))
	refused("the bundle twice", append(bytes.Clone(res.Bundle), res.Bundle...))
}

// TestTenantImport_RefusesChangedBundleFromTrustedSigner signs each changed
// bundle again with the trusted key, so the checks behind the signature are
// what refuses it.
func TestTenantImport_RefusesChangedBundleFromTrustedSigner(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC5)
	signer := newTestTenantBundleSigner(t)
	svc := newTenantExportService(t, signer)
	res := exportAcme(t, svc, keyRef)
	cases := map[string]struct {
		mutate   func(b *TenantBundle)
		database string
	}{
		"manifest":         {mutate: func(b *TenantBundle) { b.SealedManifest[len(b.SealedManifest)/2] ^= 0x80 }},
		"bundle id":        {mutate: func(b *TenantBundle) { b.BundleID = "another" }},
		"tenant id":        {mutate: func(b *TenantBundle) { b.TenantID = "mallory" }},
		"dropped database": {mutate: func(b *TenantBundle) { b.Databases = b.Databases[:2] }},
		"added database": {mutate: func(b *TenantBundle) {
			b.Databases = append(b.Databases, tenantBundleEntry{Name: "extra", Stored: b.Databases[0].Stored})
		}},
		"payload": {mutate: func(b *TenantBundle) { b.Databases[1].Stored[20] ^= 0x01 }, database: "orders"},
		"renamed": {mutate: func(b *TenantBundle) { b.Databases[2].Name = "zebra" }, database: "zebra"},
		"swapped": {mutate: func(b *TenantBundle) {
			b.Databases[0].Stored, b.Databases[1].Stored = b.Databases[1].Stored, b.Databases[0].Stored
		}, database: "metrics"},
		"reordered": {mutate: func(b *TenantBundle) {
			b.Databases[0], b.Databases[1] = b.Databases[1], b.Databases[0]
		}, database: "orders"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			data := mutateTenantBundle(t, res.Bundle, func(b *TenantBundle) {
				tc.mutate(b)
				signTenantBundle(t, signer, b)
			})
			dst := &memTenantTarget{}
			_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: data, Isolation: tenant.IsolationVolume})
			var tampered *TenantBundleTamperedError
			if !errors.As(err, &tampered) || tampered.Database != tc.database {
				t.Fatalf("err = %v, want *TenantBundleTamperedError at database %q", err, tc.database)
			}
			if !strings.Contains(err.Error(), "failed to authenticate") {
				t.Fatalf("message = %q", err)
			}
			if len(dst.verbs) != 0 {
				t.Fatalf("the target was called: %v", dst.verbs)
			}
		})
	}
}

func TestTenantImport_RefusesUnknownFormatVersion(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC6)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	data := mutateTenantBundle(t, exportAcme(t, svc, keyRef).Bundle, func(b *TenantBundle) { b.FormatVersion = 99 })
	dst := &memTenantTarget{}
	_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: data, Isolation: tenant.IsolationPrefix})
	var version *TenantBundleVersionError
	if !errors.As(err, &version) || version.FormatVersion != 99 || len(dst.verbs) != 0 {
		t.Fatalf("err = %v, verbs = %v, want *TenantBundleVersionError(99) and no verb", err, dst.verbs)
	}
}

func TestTenantImport_KeyRefOverrideAndWrongKey(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC7)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	res := exportAcme(t, svc, keyRef)

	dst := &memTenantTarget{}
	_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix, DecryptionKeyRef: writeTestKeyFile(t, 0xC8)})
	var unwrap *BackupDecryptionFailedError
	if !errors.As(err, &unwrap) || len(dst.verbs) != 0 {
		t.Fatalf("wrong key: err = %v, verbs = %v, want *BackupDecryptionFailedError and no verb", err, dst.verbs)
	}

	// The same key under another name on the importing deployment.
	kek, err := os.ReadFile(filepath.Join(sharedKeyDir, keyRef))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	const renamed = "tenant-export-renamed.key"
	if err := os.WriteFile(filepath.Join(sharedKeyDir, renamed), kek, 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.Remove(filepath.Join(sharedKeyDir, keyRef)); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	dst = &memTenantTarget{}
	if _, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix, DecryptionKeyRef: renamed}); err != nil {
		t.Fatalf("renamed key: %v", err)
	}
	assertAcmeContent(t, dst)
}

func TestTenantImport_RefusesUnknownIsolationRung(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xC9)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	res := exportAcme(t, svc, keyRef)
	for _, iso := range []tenant.IsolationType{"", "shared", "PREFIX"} {
		dst := &memTenantTarget{}
		_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: iso})
		var rung *TenantImportIsolationError
		if !errors.As(err, &rung) || rung.Isolation != iso || len(dst.verbs) != 0 {
			t.Fatalf("rung %q: err = %v, verbs = %v", iso, err, dst.verbs)
		}
	}
}

func TestTenantExport_Refusals(t *testing.T) {
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	keyRef := writeTestKeyFile(t, 0xCA)

	src := tenantExportFixture()
	var noTenant *TenantExportEmptyTenantError
	if _, err := svc.ExportTenant(t.Context(), src, ExportTenantOptions{KeyRef: keyRef}); !errors.As(err, &noTenant) {
		t.Fatalf("no tenant: err = %v", err)
	}
	var noKey *TenantExportKeyRequiredError
	if _, err := svc.ExportTenant(t.Context(), src, ExportTenantOptions{TenantID: "acme"}); !errors.As(err, &noKey) {
		t.Fatalf("no key: err = %v", err)
	}
	var noSigner *TenantExportSigningKeyRequiredError
	unsigned := mustNewBackupService(t, nil).(*BackupService)
	if _, err := unsigned.ExportTenant(t.Context(), src, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef}); !errors.As(err, &noSigner) {
		t.Fatalf("no signing key: err = %v", err)
	}
	var badKey *BackupDecryptionFailedError
	if _, err := svc.ExportTenant(t.Context(), src, ExportTenantOptions{TenantID: "acme", KeyRef: "absent.key"}); !errors.As(err, &badKey) {
		t.Fatalf("absent key: err = %v", err)
	}
	if src.reads != 0 {
		t.Fatalf("the refused exports read the tenant's data %d times", src.reads)
	}

	boom := errors.New("store unavailable")
	acme := tenantExportFixture().dbs
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	for name, tc := range map[string]struct {
		ctx  context.Context
		src  *memTenantSource
		want error
	}{
		"policy":       {t.Context(), &memTenantSource{dbs: acme, policyErr: boom}, boom},
		"list":         {t.Context(), &memTenantSource{listErr: boom}, boom},
		"snapshot":     {t.Context(), &memTenantSource{dbs: acme, snapErr: boom}, boom},
		"listed twice": {t.Context(), &memTenantSource{dbs: acme, twice: true}, errTenantDatabaseListedTwice},
		"cancelled":    {cancelled, &memTenantSource{dbs: acme}, context.Canceled},
	} {
		_, err := svc.ExportTenant(tc.ctx, tc.src, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
		var exportErr *TenantExportError
		if !errors.As(err, &exportErr) || exportErr.TenantID != "acme" || !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want *TenantExportError wrapping %v", name, err, tc.want)
		}
	}
}

// TestTenantExport_StrictTenantSealedOnlyUnderItsOwnKey gives the operator's
// key directory a file with the name of the tenant's key: a strict tenant's
// bundle opens with the tenant's key and never with that file.
func TestTenantExport_StrictTenantSealedOnlyUnderItsOwnKey(t *testing.T) {
	const keyRef = "acme-strict"
	tenantDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(tenantDir, keyRef), bytes.Repeat([]byte{0x5A}, 32), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	if err := os.WriteFile(filepath.Join(sharedKeyDir, keyRef), bytes.Repeat([]byte{0xA5}, 32), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	tenantKeys, err := keywrap.NewSoftwareProvider(tenantDir)
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	strictSource := func() *keyedTenantSource {
		src := tenantExportFixture()
		src.strict = true
		return &keyedTenantSource{memTenantSource: src, provider: tenantKeys, keyRef: keyRef}
	}
	signer := newTestTenantBundleSigner(t)
	svc := newTenantExportService(t, signer)

	res, err := svc.ExportTenant(t.Context(), strictSource(), ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	dst := &memTenantTarget{}
	var unwrap *BackupDecryptionFailedError
	if _, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationRaft}); !errors.As(err, &unwrap) || len(dst.verbs) != 0 {
		t.Fatalf("operator's key of the same name: err = %v, verbs = %v, want *BackupDecryptionFailedError and no verb", err, dst.verbs)
	}
	if _, err := newTenantExportService(t, signer, WithKeyDir(tenantDir)).ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationRaft}); err != nil {
		t.Fatalf("tenant's own key: %v", err)
	}
	assertAcmeContent(t, dst)

	boom := errors.New("keyring sealed")
	unresolved, noProvider := strictSource(), strictSource()
	unresolved.keyErr = boom
	noProvider.provider = nil
	for name, tc := range map[string]struct {
		src    TenantDatabaseSource
		reads  *int
		keyRef string
		want   error
	}{
		"operator key":        {src: strictSource(), keyRef: writeTestKeyFile(t, 0xCF)},
		"no key source":       {src: strictSource().memTenantSource, keyRef: keyRef},
		"unresolved key":      {src: unresolved, reads: &unresolved.reads, keyRef: keyRef, want: boom},
		"no provider for key": {src: noProvider, reads: &noProvider.reads, keyRef: keyRef},
	} {
		_, err := svc.ExportTenant(t.Context(), tc.src, ExportTenantOptions{TenantID: "acme", KeyRef: tc.keyRef})
		var strictErr *TenantExportStrictKeyError
		if !errors.As(err, &strictErr) || strictErr.TenantID != "acme" {
			t.Fatalf("%s: err = %v, want *TenantExportStrictKeyError", name, err)
		}
		if tc.want != nil && (!errors.Is(err, tc.want) || !strings.Contains(err.Error(), tc.want.Error())) {
			t.Fatalf("%s: err = %v, want it to report %v", name, err, tc.want)
		}
		if tc.reads != nil && *tc.reads != 0 {
			t.Fatalf("%s: the refused export read the tenant's data %d times", name, *tc.reads)
		}
	}
}

// TestTenantExport_StrictTenantKeyThatCannotWrapIsRefused resolves a strict
// tenant's key to one its provider cannot use: the export is refused before
// any of the tenant's data is read, and falls back to no other key.
func TestTenantExport_StrictTenantKeyThatCannotWrapIsRefused(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD5) // the operator's directory holds it
	tenantKeys, err := keywrap.NewSoftwareProvider(t.TempDir())
	if err != nil {
		t.Fatalf("NewSoftwareProvider: %v", err)
	}
	src := &keyedTenantSource{memTenantSource: tenantExportFixture(), provider: tenantKeys, keyRef: keyRef}
	src.strict = true
	res, err := newTenantExportService(t, newTestTenantBundleSigner(t)).ExportTenant(t.Context(), src, ExportTenantOptions{TenantID: "acme", KeyRef: keyRef})
	var wrap *BackupDecryptionFailedError
	if res != nil || !errors.As(err, &wrap) || wrap.Err == nil {
		t.Fatalf("result = %+v, err = %v, want *BackupDecryptionFailedError with its cause", res, err)
	}
	if src.reads != 0 {
		t.Fatalf("the refused export read the tenant's data %d times", src.reads)
	}
}

// TestTenantImport_RefusesInconsistentBundleSealedWithItsOwnKey changes what a
// bundle seals and then seals and signs it again with the right keys, so only
// the checks of the opened content can refuse it.
func TestTenantImport_RefusesInconsistentBundleSealedWithItsOwnKey(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD6)
	signer := newTestTenantBundleSigner(t)
	svc := newTenantExportService(t, signer)
	res := exportAcme(t, svc, keyRef)
	seal := func(gcm cipher.AEAD, aad, plain []byte) []byte {
		t.Helper()
		stored, err := encryptShard(gcm, aad, plain)
		if err != nil {
			t.Fatalf("encryptShard: %v", err)
		}
		return stored
	}
	for name, tc := range map[string]struct {
		change   func(gcm cipher.AEAD, b *TenantBundle, m *tenantBundleManifest)
		plain    []byte // sealed in place of the manifest when set
		database string
	}{
		"manifest is not JSON":         {plain: []byte("not a manifest")},
		"manifest of another tenant":   {change: func(_ cipher.AEAD, _ *TenantBundle, m *tenantBundleManifest) { m.TenantID = "other" }},
		"manifest of another bundle":   {change: func(_ cipher.AEAD, _ *TenantBundle, m *tenantBundleManifest) { m.BundleID = "other" }},
		"manifest of another key":      {change: func(_ cipher.AEAD, _ *TenantBundle, m *tenantBundleManifest) { m.KeyRef = "other" }},
		"manifest of another provider": {change: func(_ cipher.AEAD, _ *TenantBundle, m *tenantBundleManifest) { m.ProviderID = "other" }},
		"manifest of another format":   {change: func(_ cipher.AEAD, _ *TenantBundle, m *tenantBundleManifest) { m.FormatVersion++ }},
		"another algorithm":            {change: func(_ cipher.AEAD, _ *TenantBundle, m *tenantBundleManifest) { m.Algorithm = "none" }},
		"database sealed for another tenant": {change: func(gcm cipher.AEAD, b *TenantBundle, m *tenantBundleManifest) {
			b.Databases[1].Stored = seal(gcm, buildTenantDatabaseAAD(b.BundleID, "other", "orders", b.FormatVersion), []byte("not acme's"))
			m.Databases[1].Digest = shardDigest(b.Databases[1].Stored)
		}, database: "orders"},
		"database sealed for another bundle": {change: func(gcm cipher.AEAD, b *TenantBundle, m *tenantBundleManifest) {
			b.Databases[1].Stored = seal(gcm, buildTenantDatabaseAAD("other", b.TenantID, "orders", b.FormatVersion), []byte("an older export"))
			m.Databases[1].Digest = shardDigest(b.Databases[1].Stored)
		}, database: "orders"},
		"database sealed under another name": {change: func(gcm cipher.AEAD, b *TenantBundle, m *tenantBundleManifest) {
			b.Databases[1].Stored = seal(gcm, buildTenantDatabaseAAD(b.BundleID, b.TenantID, "users", b.FormatVersion), []byte("alice;bob"))
			m.Databases[1].Digest = shardDigest(b.Databases[1].Stored)
		}, database: "orders"},
		"manifest names another database": {change: func(_ cipher.AEAD, _ *TenantBundle, m *tenantBundleManifest) { m.Databases[1].Name = "other" }, database: "orders"},
		"manifest has another digest": {change: func(_ cipher.AEAD, _ *TenantBundle, m *tenantBundleManifest) {
			m.Databases[1].Digest = m.Databases[0].Digest
		}, database: "orders"},
		"unchanged": {},
	} {
		t.Run(name, func(t *testing.T) {
			data := mutateTenantBundle(t, res.Bundle, func(b *TenantBundle) {
				gcm, err := svc.resolveDEK(t.Context(), &backupEntry{
					info:     BackupInfo{ID: b.BundleID},
					envelope: &BackupEnvelope{FormatVersion: envelopeFormatVersion, ProviderID: b.ProviderID, KeyRef: b.KeyRef, WrappedDEK: b.WrappedDEK},
				}, "")
				if err != nil {
					t.Fatalf("resolveDEK: %v", err)
				}
				plain, err := decryptShard(gcm, buildTenantManifestAAD(b), b.SealedManifest)
				if err != nil {
					t.Fatalf("decryptShard: %v", err)
				}
				var manifest tenantBundleManifest
				if err := json.Unmarshal(plain, &manifest); err != nil {
					t.Fatalf("Unmarshal: %v", err)
				}
				if tc.change != nil {
					tc.change(gcm, b, &manifest)
				}
				if plain, err = json.Marshal(&manifest); err != nil {
					t.Fatalf("Marshal: %v", err)
				}
				if tc.plain != nil {
					plain = tc.plain
				}
				b.SealedManifest = seal(gcm, buildTenantManifestAAD(b), plain)
				sig, err := signer.sign(buildTenantBundleSignedMessage(b))
				if err != nil {
					t.Fatalf("sign: %v", err)
				}
				b.Signature = sig
			})
			dst := &memTenantTarget{}
			_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: data, Isolation: tenant.IsolationPrefix})
			if tc.change == nil && tc.plain == nil {
				// Sealing again is not itself what the import refuses.
				if err != nil {
					t.Fatalf("unchanged content: %v", err)
				}
				assertAcmeContent(t, dst)
				return
			}
			var tampered *TenantBundleTamperedError
			if !errors.As(err, &tampered) || tampered.Database != tc.database {
				t.Fatalf("err = %v, want *TenantBundleTamperedError at database %q", err, tc.database)
			}
			if len(dst.verbs) != 0 {
				t.Fatalf("the target was called: %v", dst.verbs)
			}
		})
	}
}

// TestTenantImport_DataKeyHolderCannotForgeABundle gives the bundle's data key
// to someone without the signing key: a manifest they seal again, and a
// signature the trusted key made without the bundle context, are both refused.
func TestTenantImport_DataKeyHolderCannotForgeABundle(t *testing.T) {
	signer := newTestTenantBundleSigner(t)
	svc := newTenantExportService(t, signer)
	res := exportAcme(t, svc, writeTestKeyFile(t, 0xD8))
	for name, forge := range map[string]func(b *TenantBundle){
		"manifest sealed again": func(b *TenantBundle) {
			gcm, err := svc.resolveDEK(t.Context(), &backupEntry{
				info:     BackupInfo{ID: b.BundleID},
				envelope: &BackupEnvelope{FormatVersion: envelopeFormatVersion, ProviderID: b.ProviderID, KeyRef: b.KeyRef, WrappedDEK: b.WrappedDEK},
			}, "")
			if err != nil {
				t.Fatalf("resolveDEK: %v", err)
			}
			plain, err := decryptShard(gcm, buildTenantManifestAAD(b), b.SealedManifest)
			if err != nil {
				t.Fatalf("decryptShard: %v", err)
			}
			if b.SealedManifest, err = encryptShard(gcm, buildTenantManifestAAD(b), plain); err != nil {
				t.Fatalf("encryptShard: %v", err)
			}
		},
		"signed without the context": func(b *TenantBundle) {
			var msg bytes.Buffer
			writeLenPrefixed(&msg, buildTenantManifestAAD(b))
			writeLenPrefixed(&msg, b.SealedManifest)
			writeLenPrefixed(&msg, b.SignerPublicKey)
			sig, err := signer.sign(msg.Bytes())
			if err != nil {
				t.Fatalf("sign: %v", err)
			}
			b.Signature = sig
		},
	} {
		t.Run(name, func(t *testing.T) {
			dst := &memTenantTarget{}
			_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{
				Bundle: mutateTenantBundle(t, res.Bundle, forge), Isolation: tenant.IsolationPrefix,
			})
			var refused *TenantBundleSignatureError
			if !errors.As(err, &refused) || refused.Reason != tenantBundleBadSignature {
				t.Fatalf("err = %v, want *TenantBundleSignatureError: %s", err, tenantBundleBadSignature)
			}
			if len(dst.verbs) != 0 {
				t.Fatalf("the target was called: %v", dst.verbs)
			}
		})
	}
}

// TestTenantImport_CancelledBeforeTheRestoreWritesNothing cancels the import
// before its bundle is opened.
func TestTenantImport_CancelledBeforeTheRestoreWritesNothing(t *testing.T) {
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	res := exportAcme(t, svc, writeTestKeyFile(t, 0xD7))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	dst := &memTenantTarget{}
	got, err := svc.ImportTenant(ctx, dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix})
	if got != nil || !errors.Is(err, context.Canceled) || len(dst.verbs) != 0 {
		t.Fatalf("result = %+v, err = %v, verbs = %v, want context.Canceled and no verb", got, err, dst.verbs)
	}
}

// TestTenantImport_FailedRestoreRemovesNothingAndReportsIncomplete fails the
// second of three databases: the tenant and the first database stay, the third
// is never tried, and the tenant is not activated.
func TestTenantImport_FailedRestoreRemovesNothingAndReportsIncomplete(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCC)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	res := exportAcme(t, svc, keyRef)
	boom := errors.New("disk full")
	dst := &memTenantTarget{failOn: "orders", failErr: boom}

	got, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationBarrier})
	var incomplete *TenantImportIncompleteError
	if got != nil || !errors.As(err, &incomplete) || !errors.Is(err, boom) {
		t.Fatalf("result = %+v, err = %v, want *TenantImportIncompleteError wrapping the restore's error", got, err)
	}
	if incomplete.TenantID != "acme" || incomplete.Database != "orders" {
		t.Fatalf("incomplete at %q/%q, want acme/orders", incomplete.TenantID, incomplete.Database)
	}
	if msg := err.Error(); !strings.Contains(msg, "acme") || !strings.Contains(msg, "orders") || !strings.Contains(msg, "nothing was removed") {
		t.Fatalf("message = %q", msg)
	}
	if want := []string{"create acme", "restore acme/metrics", "restore acme/orders"}; !slices.Equal(dst.verbs, want) {
		t.Fatalf("verbs = %v, want %v", dst.verbs, want)
	}
	if dst.active || len(dst.dbs) != 1 || !bytes.Equal(dst.dbs["metrics"], tenantExportFixture().dbs["acme"]["metrics"]) {
		t.Fatalf("after the failure: active=%v databases=%d, want the restored database kept and the tenant not active", dst.active, len(dst.dbs))
	}
}

// TestTenantImport_OutcomeOfAnUnfinishedImport covers every way an import does
// not finish: before the restore it is *TenantImportError, after it started
// *TenantImportIncompleteError, whatever the target reports.
func TestTenantImport_OutcomeOfAnUnfinishedImport(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xCB)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	res := exportAcme(t, svc, keyRef)
	boom, other := errors.New("disk full"), errors.New("onboarding stopped")
	own := &TenantImportIncompleteError{TenantID: "acme", Err: boom}
	for name, tc := range map[string]struct {
		dst        *memTenantTarget
		incomplete bool
		database   string
		want       []error
		restored   int
	}{
		"create refused":               {dst: &memTenantTarget{createErr: boom}, want: []error{boom}},
		"target reports incomplete":    {dst: &memTenantTarget{createErr: own}, incomplete: true, want: []error{own}},
		"restore never run":            {dst: &memTenantTarget{skipRestore: true}, incomplete: true, want: []error{errTenantRestoreSkipped}},
		"activation failed":            {dst: &memTenantTarget{activateErr: boom}, incomplete: true, want: []error{boom}, restored: 3},
		"restore error swallowed":      {dst: &memTenantTarget{failOn: "users", failErr: boom, swallow: true}, incomplete: true, database: "users", want: []error{boom}, restored: 2},
		"restore error replaced":       {dst: &memTenantTarget{failOn: "users", failErr: boom, replaceErr: other}, incomplete: true, database: "users", want: []error{boom, other}, restored: 2},
		"cancelled after one database": {dst: &memTenantTarget{}, incomplete: true, want: []error{context.Canceled}, restored: 1},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if name == "cancelled after one database" {
				tc.dst.onRestore = cancel
			}
			got, err := svc.ImportTenant(ctx, tc.dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix})
			if got != nil {
				t.Fatalf("result = %+v, want none", got)
			}
			var incomplete *TenantImportIncompleteError
			var refused *TenantImportError
			if tc.incomplete {
				if !errors.As(err, &incomplete) || incomplete.TenantID != "acme" || incomplete.Database != tc.database {
					t.Fatalf("err = %v, want *TenantImportIncompleteError at database %q", err, tc.database)
				}
			} else if !errors.As(err, &refused) || refused.TenantID != "acme" || errors.As(err, &incomplete) {
				t.Fatalf("err = %v, want *TenantImportError", err)
			}
			for _, want := range tc.want {
				if !errors.Is(err, want) || !strings.Contains(err.Error(), want.Error()) {
					t.Fatalf("err = %v, want it to report %v", err, want)
				}
			}
			if len(tc.dst.dbs) != tc.restored {
				t.Fatalf("%d databases on the target, want the %d restored ones kept", len(tc.dst.dbs), tc.restored)
			}
		})
	}
}

// tenantBundleKeyForm encodes the public form of a signer with one key, der,
// under the name algorithm.
func tenantBundleKeyForm(algorithm string, der []byte) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte(algorithm))
	writeLenPrefixed(&buf, der)
	return buf.Bytes()
}

// TestTenantBundleSignature_Refusals covers every way a bundle's signature is
// refused; none of them reaches the target.
func TestTenantBundleSignature_Refusals(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xD2)
	exporter, other := newTestTenantBundleSigner(t), newTestTenantBundleSigner(t)
	importer := newTenantExportService(t, exporter)
	trusted := exportAcme(t, importer, keyRef).Bundle
	untrusted := exportAcme(t, newTenantExportService(t, other), keyRef).Bundle

	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	ecPub, err := x509.MarshalPKIXPublicKey(ecKey.Public())
	if err != nil {
		t.Fatalf("MarshalPKIXPublicKey: %v", err)
	}
	ecForm := tenantBundleKeyForm(string(vlog.SignatureEd25519), ecPub)
	trusting := func(pub []byte) *BackupService {
		return mustNewBackupService(t, nil, WithTenantBundleSigning(nil, [][]byte{pub})).(*BackupService)
	}
	signedAs := func(pub []byte) []byte {
		return mutateTenantBundle(t, trusted, func(b *TenantBundle) { b.SignerPublicKey = pub })
	}
	for _, tc := range []struct {
		name   string
		svc    *BackupService
		bundle []byte
		reason string
	}{
		{"untrusted signer", importer, untrusted, tenantBundleUntrustedSigner},
		{"untrusted signer named as the trusted one", importer, mutateTenantBundle(t, untrusted, func(b *TenantBundle) { b.SignerPublicKey = exporter.PublicKey() }), tenantBundleBadSignature},
		{"flipped signature byte", importer, mutateTenantBundle(t, trusted, func(b *TenantBundle) { b.Signature[7] ^= 0x01 }), tenantBundleBadSignature},
		{"truncated signature", importer, mutateTenantBundle(t, trusted, func(b *TenantBundle) { b.Signature = b.Signature[:10] }), tenantBundleBadSignature},
		{"changed header", importer, mutateTenantBundle(t, trusted, func(b *TenantBundle) { b.TenantID = "mallory" }), tenantBundleBadSignature},
		{"changed wrapped key", importer, mutateTenantBundle(t, trusted, func(b *TenantBundle) { b.WrappedDEK[0] ^= 0x01 }), tenantBundleBadSignature},
		{"no signature", importer, mutateTenantBundle(t, trusted, func(b *TenantBundle) { b.Signature = nil }), tenantBundleUnsigned},
		{"no signer", importer, signedAs(nil), tenantBundleUnsigned},
		{"empty trust set", mustNewBackupService(t, nil, WithTenantBundleSigning(exporter, nil)).(*BackupService), trusted, tenantBundleUntrustedSigner},
		{"no signing configured", mustNewBackupService(t, nil).(*BackupService), trusted, tenantBundleUntrustedSigner},
		{"trusted entry is no key", trusting([]byte("junk")), signedAs([]byte("junk")), tenantBundleBadSignature},
		{"trusted entry names another key type", trusting(ecForm), signedAs(ecForm), tenantBundleBadSignature},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dst := &memTenantTarget{}
			_, err := tc.svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: tc.bundle, Isolation: tenant.IsolationPrefix})
			var sigErr *TenantBundleSignatureError
			if !errors.As(err, &sigErr) || sigErr.Reason != tc.reason || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("err = %v, want *TenantBundleSignatureError %q", err, tc.reason)
			}
			if len(dst.verbs) != 0 {
				t.Fatalf("the target was called: %v", dst.verbs)
			}
		})
	}
}

// TestTenantBundleRefusals_Messages pins what each refusal tells the operator.
// A name taken from an untrusted bundle or request is quoted, so it cannot
// forge a line of a log.
func TestTenantBundleRefusals_Messages(t *testing.T) {
	const forged = "a\nb"
	boom := errors.New("store unavailable")
	for want, err := range map[string]error{
		"service: a tenant export needs a tenant id":                                                         &TenantExportEmptyTenantError{},
		"service: a tenant export needs a key reference: a tenant bundle is never plaintext":                 &TenantExportKeyRequiredError{},
		"service: a tenant export needs a tenant bundle signing key in the server configuration":             &TenantExportSigningKeyRequiredError{},
		"service: tenant acme is strictly isolated: its export must be sealed under the tenant's own key":    &TenantExportStrictKeyError{TenantID: "acme"},
		"service: export of tenant acme failed: store unavailable":                                           &TenantExportError{TenantID: "acme", Err: boom},
		"service: export of tenant acme database orders failed: store unavailable":                           &TenantExportError{TenantID: "acme", Database: "orders", Err: boom},
		"service: tenant bundle is malformed: trailing bytes":                                                &TenantBundleMalformedError{Reason: "trailing bytes"},
		"service: tenant bundle format version 99 is not supported":                                          &TenantBundleVersionError{FormatVersion: 99},
		`service: tenant bundle "a\nb" failed to authenticate`:                                               &TenantBundleTamperedError{BundleID: forged},
		`service: tenant bundle "a\nb" failed to authenticate at database "a\nb"`:                            &TenantBundleTamperedError{BundleID: forged, Database: forged},
		`service: tenant bundle "a\nb" refused: the bundle is not signed`:                                    &TenantBundleSignatureError{BundleID: forged, Reason: tenantBundleUnsigned},
		`service: tenant bundle "a\nb" refused: the signature algorithm "a\nb" is not allowed`:               &TenantBundleAlgorithmError{BundleID: forged, Use: tenantBundleSignatureUse, Algorithm: forged},
		"service: a tenant bundle names its key wrap algorithm, and the key-wrap provider does not name one": &TenantBundleAlgorithmError{Use: tenantBundleKeyWrapUse},
		`service: a tenant import needs an isolation rung (prefix, barrier, volume or raft), got "a\nb"`:     &TenantImportIsolationError{Isolation: forged},
	} {
		if got := err.Error(); got != want {
			t.Errorf("message = %q, want %q", got, want)
		}
	}
}

// tenantBundleKeyFiles returns signer's signing-key file and trust file. Each
// block names its key's algorithm; class, unless empty, is the first block's
// Class header.
func tenantBundleKeyFiles(t *testing.T, signer *TenantBundleSigner, class string) (private, public []byte) {
	t.Helper()
	for i, key := range signer.keys {
		name, _ := tenantBundleKeyAlgorithm(key.Public())
		headers := map[string]string{"Algorithm": name}
		if i == 0 && class != "" {
			headers["Class"] = class
		}
		der, err := x509.MarshalPKCS8PrivateKey(key)
		if err != nil {
			t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
		}
		private = append(private, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Headers: headers, Bytes: der})...)
		if der, err = x509.MarshalPKIXPublicKey(key.Public()); err != nil {
			t.Fatalf("MarshalPKIXPublicKey: %v", err)
		}
		public = append(public, pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Headers: headers, Bytes: der})...)
	}
	return private, public
}

// TestLoadTenantBundleSigning reads the signing key and the trust set from the
// key directory, and refuses a path and every file that is not the key asked
// for, without naming the directory.
func TestLoadTenantBundleSigning(t *testing.T) {
	dir := t.TempDir()
	write := func(name string, data []byte) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			t.Fatalf("WriteFile: %v", err)
		}
	}
	signer := newTestTenantBundleSigner(t)
	private, public := tenantBundleKeyFiles(t, signer, "")
	write("bundle.key", private)
	write("peer.pub", public)
	write("two.pub", append(bytes.Clone(public), public...))
	write("junk.key", pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("junk")}))
	write("junk.pub", pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: []byte("junk")}))
	ecKey, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	write("text", []byte("not a key"))
	block := func(kind string, der []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("marshal key: %v", err)
		}
		return pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der})
	}
	// Valid keys, so only the size and the block type can refuse them.
	write("large", append(bytes.Clone(private), bytes.Repeat([]byte{'\n'}, tenantBundleKeyFileLimit)...))
	der, err := x509.MarshalPKCS8PrivateKey(signer.keys[0])
	write("label.key", block("OTHER KEY", der, err))
	der, err = x509.MarshalPKCS8PrivateKey(ecKey)
	write("ec.key", block("PRIVATE KEY", der, err))
	der, err = x509.MarshalPKIXPublicKey(ecKey.Public())
	write("ec.pub", block("PUBLIC KEY", der, err))
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatalf("Mkdir: %v", err)
	}

	got, trust, err := LoadTenantBundleSigning(dir, "bundle.key", []string{"peer.pub"})
	if err != nil {
		t.Fatalf("LoadTenantBundleSigning: %v", err)
	}
	if !bytes.Equal(got.PublicKey(), signer.PublicKey()) || len(trust) != 1 || !bytes.Equal(trust[0], signer.PublicKey()) {
		t.Fatal("the loaded signer or trust set does not match the files")
	}
	keyRef := writeTestKeyFile(t, 0xD4)
	loaded := mustNewBackupService(t, nil, WithTenantBundleSigning(got, trust)).(*BackupService)
	if _, err := loaded.ImportTenant(t.Context(), &memTenantTarget{}, ImportTenantOptions{Bundle: exportAcme(t, loaded, keyRef).Bundle, Isolation: tenant.IsolationPrefix}); err != nil {
		t.Fatalf("round trip with the loaded keys: %v", err)
	}

	if s, tr, err := LoadTenantBundleSigning("", "", nil); s != nil || tr != nil || err != nil {
		t.Fatalf("unconfigured: got signer=%v trust=%v err=%v, want nothing", s != nil, tr, err)
	}
	var noDir *BackupKeyDirNotConfiguredError
	if _, _, err := LoadTenantBundleSigning("", "bundle.key", nil); !errors.As(err, &noDir) {
		t.Fatalf("no key directory: err = %v, want *BackupKeyDirNotConfiguredError", err)
	}
	for name, tc := range map[string]struct {
		dir, signing string
		trust        []string
		reason       string
	}{
		"directory absent":            {dir: filepath.Join(dir, "absent"), signing: "bundle.key", reason: "the key directory cannot be opened"},
		"signing key by path":         {dir: dir, signing: "sub/../bundle.key", reason: "is not a bare file name"},
		"signing key outside":         {dir: dir, signing: "..", reason: "is not a bare file name"},
		"signing key absent":          {dir: dir, signing: "absent.key", reason: "cannot be read"},
		"signing key is a directory":  {dir: dir, signing: "sub", reason: "is not a regular file"},
		"signing key not PEM":         {dir: dir, signing: "text", reason: "is not one or two PRIVATE KEY PEM blocks"},
		"signing key too large":       {dir: dir, signing: "large", reason: "is larger than a key file"},
		"signing key is a public key": {dir: dir, signing: "peer.pub", reason: "is not one or two PRIVATE KEY PEM blocks"},
		"signing key mislabelled":     {dir: dir, signing: "label.key", reason: "is not one or two PRIVATE KEY PEM blocks"},
		"signing key does not parse":  {dir: dir, signing: "junk.key", reason: "holds a PRIVATE KEY block without"},
		"signing key of another type": {dir: dir, signing: "ec.key", reason: "holds a PRIVATE KEY block without"},
		"trust name empty":            {dir: dir, trust: []string{""}, reason: "is not a bare file name"},
		"trust name is the directory": {dir: dir, trust: []string{"."}, reason: "is not a bare file name"},
		"trust absent":                {dir: dir, trust: []string{"peer.pub", "absent.pub"}, reason: "cannot be read"},
		"trust is a private key":      {dir: dir, trust: []string{"bundle.key"}, reason: "is not one or two PUBLIC KEY PEM blocks"},
		"trust holds four keys":       {dir: dir, trust: []string{"two.pub"}, reason: "is not one or two PUBLIC KEY PEM blocks"},
		"trust does not parse":        {dir: dir, trust: []string{"junk.pub"}, reason: "does not hold a public key"},
		"trust of another type":       {dir: dir, trust: []string{"ec.pub"}, reason: "holds a PUBLIC KEY block without"},
	} {
		t.Run(name, func(t *testing.T) {
			s, tr, err := LoadTenantBundleSigning(tc.dir, tc.signing, tc.trust)
			var keyErr *TenantBundleKeyError
			if s != nil || tr != nil || !errors.As(err, &keyErr) {
				t.Fatalf("err = %v, want *TenantBundleKeyError and no keys", err)
			}
			if !strings.Contains(keyErr.Reason, tc.reason) {
				t.Fatalf("reason = %q, want it to say %q", keyErr.Reason, tc.reason)
			}
			if strings.Contains(err.Error(), dir) {
				t.Fatalf("the refusal names the key directory: %v", err)
			}
		})
	}
}
