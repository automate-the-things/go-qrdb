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
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// namedWrapProvider is a key-wrap provider that names its algorithm and counts
// the keys it unwraps.
type namedWrapProvider struct {
	fakeKeyWrapProvider
	algorithm string
	unwraps   int
}

func (p *namedWrapProvider) KeyWrapAlgorithm() string { return p.algorithm }

func (p *namedWrapProvider) Unwrap(ctx context.Context, keyRef string, wrapped []byte) ([]byte, error) {
	p.unwraps++
	return p.fakeKeyWrapProvider.Unwrap(ctx, keyRef, wrapped)
}

// bundleSignerOf returns a signer with a new key of each named algorithm.
func bundleSignerOf(t *testing.T, algorithms ...string) *TenantBundleSigner {
	t.Helper()
	keys := make([]crypto.Signer, 0, len(algorithms))
	for _, name := range algorithms {
		var key crypto.Signer
		var err error
		switch name {
		case "ed25519":
			_, key, err = ed25519.GenerateKey(rand.Reader)
		case "ecdsa-p256-sha256":
			key, err = ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		case "ml-dsa-44":
			key, err = mldsa.GenerateKey(mldsa.MLDSA44())
		case "ml-dsa-65":
			key, err = mldsa.GenerateKey(mldsa.MLDSA65())
		case "ml-dsa-87":
			key, err = mldsa.GenerateKey(mldsa.MLDSA87())
		default:
			t.Fatalf("no key of the algorithm %q", name)
		}
		if err != nil {
			t.Fatalf("generate %s: %v", name, err)
		}
		keys = append(keys, key)
	}
	signer, err := newTenantBundleSigner(keys...)
	if err != nil {
		t.Fatalf("newTenantBundleSigner(%v): %v", algorithms, err)
	}
	return signer
}

// signerNames are the algorithm names a signer's public form carries.
func signerNames(form []byte) []string {
	var names []string
	for _, k := range decodeTenantBundleKeys(form) {
		names = append(names, k.algorithm)
	}
	return names
}

// renameSignerKey returns form with its key i under the name algorithm.
func renameSignerKey(form []byte, i int, algorithm string) []byte {
	var buf bytes.Buffer
	for at, k := range decodeTenantBundleKeys(form) {
		if at == i {
			k.algorithm = algorithm
		}
		writeLenPrefixed(&buf, []byte(k.algorithm))
		writeLenPrefixed(&buf, k.der)
	}
	return buf.Bytes()
}

// refusedImport imports data, which must be refused before the target is
// called, and returns the refusal.
func refusedImport(t *testing.T, svc *BackupService, data []byte) error {
	t.Helper()
	dst := &memTenantTarget{}
	_, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: data, Isolation: tenant.IsolationPrefix})
	if err == nil || len(dst.verbs) != 0 {
		t.Fatalf("err = %v, target calls = %v, want a refusal before any", err, dst.verbs)
	}
	return err
}

func TestTenantBundle_NamesItsAlgorithms(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xE0)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	data := exportAcme(t, svc, keyRef).Bundle
	b, err := DecodeTenantBundle(data)
	if err != nil {
		t.Fatalf("DecodeTenantBundle: %v", err)
	}
	if b.keyWrapAlgorithm != "AES-256-GCM" || b.contentAlgorithm != "AES-256-GCM" {
		t.Errorf("key wrap = %q, content = %q, want AES-256-GCM for both", b.keyWrapAlgorithm, b.contentAlgorithm)
	}
	if got, want := signerNames(b.SignerPublicKey), []string{"ed25519", "ml-dsa-65"}; !slices.Equal(got, want) {
		t.Errorf("signature algorithms = %v, want %v", got, want)
	}
	// Each name is inside what the signature covers.
	msg := buildTenantBundleSignedMessage(b)
	for _, name := range []string{"AES-256-GCM", "ed25519", "ml-dsa-65"} {
		if !bytes.Contains(msg, []byte(name)) {
			t.Errorf("the signed message does not name %s", name)
		}
	}
	manifest, _, err := svc.openTenantBundle(t.Context(), b, "")
	if err != nil {
		t.Fatalf("openTenantBundle: %v", err)
	}
	if manifest.Algorithm != "AES-256-GCM" {
		t.Errorf("manifest algorithm = %q, want AES-256-GCM", manifest.Algorithm)
	}
}

func TestTenantBundle_ChangedAlgorithmNameIsRefused(t *testing.T) {
	keyRef := writeTestKeyFile(t, 0xE1)
	svc := newTenantExportService(t, newTestTenantBundleSigner(t))
	data := exportAcme(t, svc, keyRef).Bundle
	for name, change := range map[string]func(b *TenantBundle){
		"key wrap":                 func(b *TenantBundle) { b.keyWrapAlgorithm = "AES-128-GCM" },
		"key wrap removed":         func(b *TenantBundle) { b.keyWrapAlgorithm = "" },
		"content":                  func(b *TenantBundle) { b.contentAlgorithm = "AES-128-GCM" },
		"content removed":          func(b *TenantBundle) { b.contentAlgorithm = "" },
		"classical signature":      func(b *TenantBundle) { b.SignerPublicKey = renameSignerKey(b.SignerPublicKey, 0, "ecdsa-p256-sha256") },
		"post-quantum signature":   func(b *TenantBundle) { b.SignerPublicKey = renameSignerKey(b.SignerPublicKey, 1, "ml-dsa-44") },
		"signature name removed":   func(b *TenantBundle) { b.SignerPublicKey = renameSignerKey(b.SignerPublicKey, 0, "") },
		"post-quantum key dropped": dropSignature(1),
		"classical key dropped":    dropSignature(0),
		"post-quantum signature dropped": func(b *TenantBundle) {
			b.Signature = lenPrefixedList(splitTenantBundleList(b.Signature, tenantBundleSignerKeys)[0])
		},
	} {
		t.Run(name, func(t *testing.T) {
			err := refusedImport(t, svc, mutateTenantBundle(t, data, change))
			var refused *TenantBundleSignatureError
			if !errors.As(err, &refused) || refused.Reason != tenantBundleBadSignature {
				t.Fatalf("err = %v, want *TenantBundleSignatureError %q", err, tenantBundleBadSignature)
			}
		})
	}
}

// lenPrefixedList length-prefixes each field.
func lenPrefixedList(fields ...[]byte) []byte {
	var buf bytes.Buffer
	for _, f := range fields {
		writeLenPrefixed(&buf, f)
	}
	return buf.Bytes()
}

// dropSignature removes key i of a hybrid signer and its signature, and leaves
// the other as it was.
func dropSignature(i int) func(b *TenantBundle) {
	return func(b *TenantBundle) {
		k := decodeTenantBundleKeys(b.SignerPublicKey)[1-i]
		b.SignerPublicKey = tenantBundleKeyForm(k.algorithm, k.der)
		b.Signature = lenPrefixedList(splitTenantBundleList(b.Signature, tenantBundleSignerKeys)[1-i])
	}
}

// TestTenantImport_RefusesAlgorithmThePolicyDoesNotAllow imports bundles whose
// signature verifies and that name an algorithm the importing deployment does
// not accept.
func TestTenantImport_RefusesAlgorithmThePolicyDoesNotAllow(t *testing.T) {
	signer := newTestTenantBundleSigner(t)
	provider := &namedWrapProvider{fakeKeyWrapProvider: fakeKeyWrapProvider{id: "hsm"}, algorithm: "AES-256-KWP"}
	svc := newTenantExportService(t, signer, WithKeyWrapProvider(provider))
	res, err := svc.ExportTenant(t.Context(), tenantExportFixture(), ExportTenantOptions{TenantID: "acme", KeyProviderID: "hsm", KeyRef: "slot-1"})
	if err != nil {
		t.Fatalf("ExportTenant: %v", err)
	}
	resigned := func(by *TenantBundleSigner, change func(b *TenantBundle)) []byte {
		return mutateTenantBundle(t, res.Bundle, func(b *TenantBundle) {
			change(b)
			signTenantBundle(t, by, b)
		})
	}
	// The trusted signer, signing with one of its two keys alone.
	alone := func(i int) *TenantBundleSigner {
		one, err := newTenantBundleSigner(signer.keys[i])
		if err != nil {
			t.Fatalf("newTenantBundleSigner: %v", err)
		}
		return one
	}
	unchanged := func(*TenantBundle) {}
	unnamed := newTenantExportService(t, signer, WithKeyWrapProvider(&fakeKeyWrapProvider{id: "hsm"}))
	for _, tc := range []struct {
		name           string
		svc            *BackupService
		bundle         []byte
		use, algorithm string
	}{
		{"content encryption", svc, resigned(signer, func(b *TenantBundle) { b.contentAlgorithm = "ChaCha20-Poly1305" }), "content encryption", "ChaCha20-Poly1305"},
		{"key wrap", svc, resigned(signer, func(b *TenantBundle) { b.keyWrapAlgorithm = "AES-128-KWP" }), "key wrap", "AES-128-KWP"},
		{"key wrap the provider does not name", unnamed, res.Bundle, "key wrap", "AES-256-KWP"},
		{"classical signature alone", svc, resigned(alone(0), unchanged), "signature", "ed25519"},
		{"post-quantum signature alone", svc, resigned(alone(1), unchanged), "signature", "ml-dsa-65"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := refusedImport(t, tc.svc, tc.bundle)
			var refused *TenantBundleAlgorithmError
			if !errors.As(err, &refused) || refused.Use != tc.use || refused.Algorithm != tc.algorithm || refused.BundleID != res.BundleID {
				t.Fatalf("err = %v, want *TenantBundleAlgorithmError for the %s %s", err, tc.use, tc.algorithm)
			}
		})
	}
	if provider.unwraps != 0 {
		t.Fatalf("a refused import unwrapped the data key %d times", provider.unwraps)
	}

	t.Run("no name for the key wrap", func(t *testing.T) {
		data := resigned(signer, func(b *TenantBundle) { b.keyWrapAlgorithm = "" })
		var refused *TenantBundleAlgorithmError
		if err := refusedImport(t, unnamed, data); !errors.As(err, &refused) || refused.Use != "key wrap" {
			t.Fatalf("err = %v, want *TenantBundleAlgorithmError for the key wrap", err)
		}
	})
	t.Run("provider absent", func(t *testing.T) {
		var unwrap *BackupDecryptionFailedError
		if err := refusedImport(t, newTenantExportService(t, signer), res.Bundle); !errors.As(err, &unwrap) {
			t.Fatalf("err = %v, want *BackupDecryptionFailedError", err)
		}
	})
	t.Run("signer with one trusted key and one other", func(t *testing.T) {
		mixed, err := newTenantBundleSigner(signer.keys[0], newTestTenantBundleSigner(t).keys[1])
		if err != nil {
			t.Fatalf("newTenantBundleSigner: %v", err)
		}
		var refused *TenantBundleSignatureError
		if err := refusedImport(t, svc, resigned(mixed, unchanged)); !errors.As(err, &refused) || refused.Reason != tenantBundleUntrustedSigner {
			t.Fatalf("err = %v, want *TenantBundleSignatureError %q", err, tenantBundleUntrustedSigner)
		}
	})
}

// TestTenantExport_RefusesProviderWithoutAnAlgorithmName exports under a
// key-wrap provider that does not name its algorithm.
func TestTenantExport_RefusesProviderWithoutAnAlgorithmName(t *testing.T) {
	provider := &fakeKeyWrapProvider{id: "hsm"}
	svc := newTenantExportService(t, newTestTenantBundleSigner(t), WithKeyWrapProvider(provider))
	shared, strict := tenantExportFixture(), tenantExportFixture()
	strict.strict = true
	for name, tc := range map[string]struct {
		src TenantDatabaseSource
		mem *memTenantSource
	}{
		"shared key":       {shared, shared},
		"tenant's own key": {&keyedTenantSource{memTenantSource: strict, provider: provider, keyRef: "slot-1"}, strict},
	} {
		_, err := svc.ExportTenant(t.Context(), tc.src, ExportTenantOptions{TenantID: "acme", KeyProviderID: "hsm", KeyRef: "slot-1"})
		var refused *TenantBundleAlgorithmError
		if !errors.As(err, &refused) || refused.Use != "key wrap" || refused.Algorithm != "" {
			t.Errorf("%s: err = %v, want *TenantBundleAlgorithmError for the key wrap", name, err)
		}
		if tc.mem.reads != 0 {
			t.Errorf("%s: the refused export read the tenant's data %d times", name, tc.mem.reads)
		}
	}
}

// TestTenantBundle_NonDefaultAlgorithmsRoundTrip exports and imports with
// signers and a key wrap other than the default ones, the signers read from
// key files.
func TestTenantBundle_NonDefaultAlgorithmsRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		class      string
		algorithms []string
	}{
		{"", []string{"ecdsa-p256-sha256", "ml-dsa-87"}},
		{"hybrid", []string{"ed25519", "ml-dsa-44"}},
		{"classical", []string{"ed25519"}},
		{"classical", []string{"ecdsa-p256-sha256"}},
		{"post-quantum", []string{"ml-dsa-87"}},
	} {
		t.Run(strings.Join(tc.algorithms, "+"), func(t *testing.T) {
			dir := t.TempDir()
			private, public := tenantBundleKeyFiles(t, bundleSignerOf(t, tc.algorithms...), tc.class)
			for name, data := range map[string][]byte{"bundle.key": private, "bundle.pub": public} {
				if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			}
			signer, trust, err := LoadTenantBundleSigning(dir, "bundle.key", []string{"bundle.pub"})
			if err != nil {
				t.Fatalf("LoadTenantBundleSigning: %v", err)
			}
			provider := &namedWrapProvider{fakeKeyWrapProvider: fakeKeyWrapProvider{id: "hsm"}, algorithm: "AES-256-KWP"}
			svc := mustNewBackupService(t, nil, WithTenantBundleSigning(signer, trust), WithKeyWrapProvider(provider)).(*BackupService)
			res, err := svc.ExportTenant(t.Context(), tenantExportFixture(), ExportTenantOptions{TenantID: "acme", KeyProviderID: "hsm", KeyRef: "slot-1"})
			if err != nil {
				t.Fatalf("ExportTenant: %v", err)
			}
			b, err := DecodeTenantBundle(res.Bundle)
			if err != nil {
				t.Fatalf("DecodeTenantBundle: %v", err)
			}
			if got := signerNames(b.SignerPublicKey); !slices.Equal(got, tc.algorithms) || b.keyWrapAlgorithm != "AES-256-KWP" {
				t.Fatalf("signature algorithms = %v, key wrap = %q, want %v and AES-256-KWP", got, b.keyWrapAlgorithm, tc.algorithms)
			}
			dst := &memTenantTarget{}
			if _, err := svc.ImportTenant(t.Context(), dst, ImportTenantOptions{Bundle: res.Bundle, Isolation: tenant.IsolationPrefix}); err != nil {
				t.Fatalf("ImportTenant: %v", err)
			}
			assertAcmeContent(t, dst)
			var refused *TenantBundleSignatureError
			flipped := mutateTenantBundle(t, res.Bundle, func(b *TenantBundle) { b.Signature[len(b.Signature)-1] ^= 0x01 })
			if err := refusedImport(t, svc, flipped); !errors.As(err, &refused) || refused.Reason != tenantBundleBadSignature {
				t.Fatalf("flipped signature: err = %v, want *TenantBundleSignatureError %q", err, tenantBundleBadSignature)
			}
		})
	}
}

// TestLoadTenantBundleSigning_RefusesWrongAlgorithmNames reads key files whose
// headers are not those of the keys they hold.
func TestLoadTenantBundleSigning_RefusesWrongAlgorithmNames(t *testing.T) {
	dir := t.TempDir()
	hybrid := newTestTenantBundleSigner(t)
	private, public := tenantBundleKeyFiles(t, hybrid, "")
	onePrivate, onePublic := tenantBundleKeyFiles(t, bundleSignerOf(t, "ed25519"), "")
	asHybrid, asHybridPub := tenantBundleKeyFiles(t, bundleSignerOf(t, "ml-dsa-65"), "classical")
	reversed := &TenantBundleSigner{keys: []crypto.Signer{hybrid.keys[1], hybrid.keys[0]}}
	revPrivate, revPublic := tenantBundleKeyFiles(t, reversed, "")
	replace := func(data []byte, old, new string) []byte {
		out := bytes.Replace(data, []byte(old), []byte(new), 1)
		if bytes.Equal(out, data) {
			t.Fatalf("the key file does not hold %q", old)
		}
		return out
	}
	for name, tc := range map[string]struct {
		private, public []byte
		want            string
	}{
		"algorithm not named":         {replace(private, "Algorithm: ed25519\n\n", ""), replace(public, "Algorithm: ed25519\n\n", ""), `names the algorithm ""`},
		"algorithm of another key":    {replace(private, "ml-dsa-65", "ml-dsa-87"), replace(public, "ml-dsa-65", "ml-dsa-87"), `names the algorithm "ml-dsa-87" for a key of the algorithm ml-dsa-65`},
		"one key without a class":     {onePrivate, onePublic, `algorithm class "hybrid" and holds the keys of a classical signer`},
		"class of another key":        {asHybrid, asHybridPub, `algorithm class "classical" and holds the keys of a post-quantum signer`},
		"post-quantum key first":      {revPrivate, revPublic, "a classical key followed by an ML-DSA key"},
		"other class on the last key": {replace(private, "Algorithm: ml-dsa-65", "Algorithm: ml-dsa-65\nClass: classical"), replace(public, "Algorithm: ml-dsa-65", "Algorithm: ml-dsa-65\nClass: classical"), `algorithm class "classical"`},
	} {
		t.Run(name, func(t *testing.T) {
			for file, data := range map[string][]byte{"wrong.key": tc.private, "wrong.pub": tc.public} {
				if err := os.WriteFile(filepath.Join(dir, file), data, 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			}
			_, _, keyErr := LoadTenantBundleSigning(dir, "wrong.key", nil)
			_, _, trustErr := LoadTenantBundleSigning(dir, "", []string{"wrong.pub"})
			for _, err := range []error{keyErr, trustErr} {
				var refused *TenantBundleKeyError
				if !errors.As(err, &refused) || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("err = %v, want *TenantBundleKeyError with %q", err, tc.want)
				}
			}
		})
	}
}

// failingSigner is a P-256 key whose private half cannot be used.
type failingSigner struct{ crypto.Signer }

func (failingSigner) Sign(_ io.Reader, _ []byte, _ crypto.SignerOpts) ([]byte, error) {
	return nil, errors.New("key unavailable")
}

func TestTenantBundleSigner_RefusesKeysThatMakeNoSigner(t *testing.T) {
	if s, err := newTenantBundleSigner(); s != nil || err == nil {
		t.Fatalf("no keys: signer = %v, err = %v, want a refusal", s, err)
	}
	other, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	var refused *TenantBundleKeyError
	if s, err := newTenantBundleSigner(other); s != nil || !errors.As(err, &refused) {
		t.Fatalf("P-384 key: signer = %v, err = %v, want *TenantBundleKeyError", s, err)
	}

	// A signing key that fails refuses the export.
	failing, err := newTenantBundleSigner(failingSigner{bundleSignerOf(t, "ecdsa-p256-sha256").keys[0]})
	if err != nil {
		t.Fatalf("newTenantBundleSigner: %v", err)
	}
	svc := newTenantExportService(t, failing)
	_, err = svc.ExportTenant(t.Context(), tenantExportFixture(), ExportTenantOptions{TenantID: "acme", KeyRef: writeTestKeyFile(t, 0xE2)})
	var exportErr *TenantExportError
	if !errors.As(err, &exportErr) || !errors.As(err, &refused) {
		t.Fatalf("err = %v, want *TenantExportError over *TenantBundleKeyError", err)
	}
}

// TestTenantBundleSignature_MalformedLists covers a public form and a
// signature that are no list of the bundle's encoding.
func TestTenantBundleSignature_MalformedLists(t *testing.T) {
	signer := newTestTenantBundleSigner(t)
	msg := []byte("message")
	sig, err := signer.sign(msg)
	if err != nil {
		t.Fatalf("sign: %v", err)
	}
	form := signer.PublicKey()
	if !verifyTenantBundleSignature(form, msg, sig) {
		t.Fatal("the signer's own signature does not verify")
	}
	sigs := splitTenantBundleList(sig, tenantBundleSignerKeys)
	for name, tc := range map[string]struct{ form, sig []byte }{
		"no form":               {nil, sig},
		"form cut short":        {form[:len(form)-1], sig},
		"form with a name only": {lenPrefixedList([]byte("ed25519")), sig},
		"form twice":            {append(bytes.Clone(form), form...), append(bytes.Clone(sig), sig...)},
		"trailing byte":         {form, append(bytes.Clone(sig), 0)},
		"third signature":       {form, lenPrefixedList(sigs[0], sigs[1], sigs[1])},
		"signatures swapped":    {form, lenPrefixedList(sigs[1], sigs[0])},
		"key that is no key":    {tenantBundleKeyForm("ed25519", []byte("junk")), lenPrefixedList(sigs[0])},
	} {
		if verifyTenantBundleSignature(tc.form, msg, tc.sig) {
			t.Errorf("%s: the signature verifies", name)
		}
	}
}

var _ keywrap.Provider = (*namedWrapProvider)(nil)
