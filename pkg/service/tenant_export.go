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
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"sort"
	"strconv"

	"github.com/jeremyhahn/go-qrdb/pkg/dek"
	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Tenant export and import (SPEC row tenant-export-import).
//
// ExportTenant writes every database a tenant owns into one bundle, sealed
// with the envelope the shard backup uses: a fresh data key per bundle,
// wrapped under a key-encryption key a keywrap.Provider names; each database's
// snapshot encrypted under the data key, bound to the bundle, the tenant and
// the database name; and a manifest, sealed under the data key and bound to
// every header field, that names each database and the SHA-256 digest of its
// stored bytes. The header names the algorithm of the key wrap and of the
// content encryption, and the signer's public form that of each signature. The
// exporting deployment signs the header and the sealed manifest
// (tenant_bundle_signing.go). So no byte of an encoded bundle can change
// without ImportTenant refusing it. A bundle is never plaintext, and there is
// no option for one.
//
// ImportTenant verifies the whole bundle (framing, format version, signature,
// the algorithms it names, data key, manifest, the exact database set, every database's digest and
// authentication tag) before it calls its target, so a refused bundle writes
// nothing. It never removes anything: a restore that fails leaves the tenant
// provisioning, with whatever was written, and is reported as
// *TenantImportIncompleteError.

// tenantBundleFormatVersion is the encoded bundle's format version.
const tenantBundleFormatVersion uint32 = 1

// tenantBundleContentAlgorithm names the encryption of a bundle's databases
// and manifest, the one newShardGCM returns.
const tenantBundleContentAlgorithm = dek.Algorithm

// tenantBundleMagic opens every encoded tenant bundle.
const tenantBundleMagic = "QRDB-TENANT-BUNDLE"

// errTenantRestoreSkipped is the cause of a *TenantImportIncompleteError whose
// target created the tenant without running the restore.
var errTenantRestoreSkipped = errors.New("the tenant was created without its databases being restored")

// errTenantDatabaseListedTwice refuses a source that names a database twice.
var errTenantDatabaseListedTwice = errors.New("database listed twice")

// TenantDatabaseSource reads a tenant's databases for ExportTenant.
type TenantDatabaseSource interface {
	tenantExportPolicySource
	// ListTenantDatabases returns the names of every database tenantID owns.
	ListTenantDatabases(ctx context.Context, tenantID string) ([]string, error)
	// SnapshotTenantDatabase returns a point-in-time snapshot of one of
	// tenantID's databases.
	SnapshotTenantDatabase(ctx context.Context, tenantID, database string) ([]byte, error)
}

// tenantExportPolicySource answers whether a tenant's export is bound by
// strict isolation. Every source answers it: a source that could stay silent
// would let a strict tenant's data out under an operator's key.
type tenantExportPolicySource interface {
	TenantExportStrict(ctx context.Context, tenantID string) (bool, error)
}

// tenantExportKeySource is a TenantDatabaseSource that resolves a tenant's own
// key-encryption key: the key-wrap provider and key reference the tenant's
// data-key keyring wraps its current version under. A strict tenant's bundle
// key is wrapped through it, never through a provider the caller names, so a
// key file of the tenant's name in another key directory never seals it.
type tenantExportKeySource interface {
	tenantExportKey(ctx context.Context, tenantID string) (keywrap.Provider, string, error)
}

// TenantImportTarget writes an imported tenant for ImportTenant. It has no
// verb that removes anything: what a failed import wrote stays, for the
// tenant's ordinary teardown.
type TenantImportTarget interface {
	// CreateImportedTenant creates the tenant on the given isolation rung
	// with its first admin, named by firstAdmin as a tenant create names it
	// (its ID, Name and IsolationType are the import's), and runs restore
	// once while the tenant is still provisioning. The tenant becomes active
	// only after restore returns nil. When restore fails, the tenant stays
	// provisioning and restore's error is returned. A target that fails
	// before restore, with the tenant already recorded, returns a
	// *TenantImportIncompleteError itself.
	CreateImportedTenant(ctx context.Context, tenantID, name string, isolation tenant.IsolationType, firstAdmin *OnboardTenantRequest, restore func(ctx context.Context) error) (*OnboardTenantResult, error)
	// RestoreTenantDatabase writes one database's snapshot into the tenant
	// being created.
	RestoreTenantDatabase(ctx context.Context, tenantID, database string, data []byte) error
}

// ExportTenantOptions selects the tenant and the key a bundle is sealed under.
type ExportTenantOptions struct {
	TenantID   string
	TenantName string
	// Isolation is the tenant's isolation rung on the source deployment,
	// recorded in the manifest for the importer's information.
	Isolation tenant.IsolationType
	// KeyProviderID names the keywrap.Provider that wraps the bundle's data
	// key; it defaults to keywrap.SoftwareProviderID. It is not consulted
	// for a strict tenant.
	KeyProviderID string
	// KeyRef is the key-encryption key the provider resolves. Required. For
	// a strict tenant it must be the tenant's own key.
	KeyRef string
}

// TenantExportResult is what ExportTenant returns.
type TenantExportResult struct {
	BundleID  string
	Databases []string // sorted
	// Bundle is the encoded, sealed bundle (DecodeTenantBundle reads it).
	Bundle []byte
}

// ImportTenantOptions selects the bundle and the isolation rung the imported
// tenant is created on.
type ImportTenantOptions struct {
	Bundle []byte
	// Isolation is the rung the tenant is created on: one of
	// tenant.IsolationPrefix, IsolationBarrier, IsolationVolume or
	// IsolationRaft. Required.
	Isolation tenant.IsolationType
	// DecryptionKeyRef overrides the bundle's recorded KeyRef, for a key
	// with another name on the importing deployment. The provider is always
	// the one the bundle names.
	DecryptionKeyRef string
	// FirstAdmin names the imported tenant's first admin, with the input a
	// tenant create takes. Its ID, Name and IsolationType are ignored: the
	// bundle names the tenant and Isolation its rung. Nothing about the
	// admin is read from the bundle.
	FirstAdmin *OnboardTenantRequest
}

// TenantImportResult is what ImportTenant returns.
type TenantImportResult struct {
	BundleID  string
	TenantID  string
	Isolation tenant.IsolationType
	Databases []string // sorted
	// Admin is the imported tenant's first admin, as a tenant create
	// answers it; nil when the target reports none.
	Admin *TenantAdminCredential
	// SO is the tenant's security officer when FirstAdmin named one.
	SO *TenantAdminCredential
}

// tenantBundleDatabase is one manifest entry.
type tenantBundleDatabase struct {
	Name   string `json:"name"`
	Digest string `json:"digest"` // hex SHA-256 of the stored (ciphertext) bytes
}

// tenantBundleManifest is the bundle's sealed manifest.
type tenantBundleManifest struct {
	FormatVersion   uint32                 `json:"format_version"`
	Algorithm       string                 `json:"algorithm"`
	BundleID        string                 `json:"bundle_id"`
	TenantID        string                 `json:"tenant_id"`
	TenantName      string                 `json:"tenant_name"`
	SourceIsolation string                 `json:"source_isolation,omitempty"`
	ProviderID      string                 `json:"provider_id"`
	KeyRef          string                 `json:"key_ref"`
	Databases       []tenantBundleDatabase `json:"databases"` // sorted by Name
}

// tenantBundleEntry is one database payload in an encoded bundle.
type tenantBundleEntry struct {
	Name   string
	Stored []byte // nonce-prepended ciphertext
}

// TenantBundle is a decoded tenant bundle. Nothing in it is trusted until
// ImportTenant has authenticated it.
type TenantBundle struct {
	FormatVersion uint32
	BundleID      string
	TenantID      string
	ProviderID    string
	KeyRef        string
	// keyWrapAlgorithm names what WrappedDEK is wrapped with, and
	// contentAlgorithm what the manifest and the databases are sealed with.
	keyWrapAlgorithm string
	contentAlgorithm string
	WrappedDEK       []byte
	SealedManifest   []byte
	// SignerPublicKey is the public form of the exporting deployment's signer,
	// which names the algorithm of each of its keys, and Signature the
	// signature of each key over buildTenantBundleSignedMessage.
	SignerPublicKey []byte
	Signature       []byte
	Databases       []tenantBundleEntry
}

// TenantExportEmptyTenantError refuses an export with no tenant ID.
type TenantExportEmptyTenantError struct{}

func (e *TenantExportEmptyTenantError) Error() string {
	return "service: a tenant export needs a tenant id"
}

// TenantExportKeyRequiredError refuses an export with no key reference.
type TenantExportKeyRequiredError struct{}

func (e *TenantExportKeyRequiredError) Error() string {
	return "service: a tenant export needs a key reference: a tenant bundle is never plaintext"
}

// TenantExportStrictKeyError refuses the export of a strictly isolated tenant
// under a key that is not the tenant's own, or whose own key cannot be
// resolved (Err). The key reference the caller gave is not repeated.
type TenantExportStrictKeyError struct {
	TenantID string
	Err      error
}

func (e *TenantExportStrictKeyError) Error() string {
	msg := "service: tenant " + e.TenantID + " is strictly isolated: its export must be sealed under the tenant's own key"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *TenantExportStrictKeyError) Unwrap() error { return e.Err }

// TenantExportError wraps a failure reading or sealing the tenant's databases.
type TenantExportError struct {
	TenantID string
	Database string
	Err      error
}

func (e *TenantExportError) Error() string {
	msg := "service: export of tenant " + e.TenantID
	if e.Database != "" {
		msg += " database " + e.Database
	}
	return msg + " failed: " + e.Err.Error()
}

func (e *TenantExportError) Unwrap() error { return e.Err }

// TenantBundleMalformedError refuses a bundle whose framing does not decode:
// a bad magic, a truncation, trailing bytes, or a database that appears twice.
type TenantBundleMalformedError struct {
	Reason string
}

func (e *TenantBundleMalformedError) Error() string {
	return "service: tenant bundle is malformed: " + e.Reason
}

// TenantBundleVersionError refuses a bundle format this build does not read.
type TenantBundleVersionError struct {
	FormatVersion uint32
}

func (e *TenantBundleVersionError) Error() string {
	return "service: tenant bundle format version " + strconv.FormatUint(uint64(e.FormatVersion), 10) + " is not supported"
}

// TenantBundleTamperedError refuses a bundle that fails authentication: its
// manifest does not open or disagrees with the header, or a database is
// missing, extra, or fails its digest or its authentication tag.
type TenantBundleTamperedError struct {
	BundleID string
	Database string
}

func (e *TenantBundleTamperedError) Error() string {
	msg := "service: tenant bundle " + strconv.Quote(e.BundleID) + " failed to authenticate"
	if e.Database != "" {
		msg += " at database " + strconv.Quote(e.Database)
	}
	return msg
}

// TenantImportIsolationError refuses an import onto a rung that does not exist.
type TenantImportIsolationError struct {
	Isolation tenant.IsolationType
}

func (e *TenantImportIsolationError) Error() string {
	return "service: a tenant import needs an isolation rung (prefix, barrier, volume or raft), got " + strconv.Quote(string(e.Isolation))
}

// TenantImportError reports that the target refused a verified bundle before
// anything was restored.
type TenantImportError struct {
	TenantID string
	Err      error
}

func (e *TenantImportError) Error() string {
	return "service: import of tenant " + e.TenantID + " failed: " + e.Err.Error()
}

func (e *TenantImportError) Unwrap() error { return e.Err }

// TenantImportIncompleteError reports an import that created the tenant and
// did not finish. The tenant is still provisioning, is not served, and keeps
// everything that was written: the import removed nothing.
type TenantImportIncompleteError struct {
	TenantID string
	// Database is the database whose restore failed; empty when the failure
	// was not in a restore.
	Database string
	Err      error
}

func (e *TenantImportIncompleteError) Error() string {
	msg := "service: import of tenant " + e.TenantID + " is incomplete"
	if e.Database != "" {
		msg += " at database " + e.Database
	}
	return msg + ", and nothing was removed: " + e.Err.Error()
}

func (e *TenantImportIncompleteError) Unwrap() error { return e.Err }

// validImportIsolation reports whether iso is a rung of the tenant model.
func validImportIsolation(iso tenant.IsolationType) bool {
	switch iso {
	case tenant.IsolationPrefix, tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft:
		return true
	}
	return false
}

// buildTenantManifestAAD binds the sealed manifest to every header field of
// the bundle, the wrapped data key included.
func buildTenantManifestAAD(b *TenantBundle) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte("qrdb-tenant-bundle-manifest"))
	writeLenPrefixed(&buf, binary.BigEndian.AppendUint32(nil, b.FormatVersion))
	writeLenPrefixed(&buf, []byte(b.BundleID))
	writeLenPrefixed(&buf, []byte(b.TenantID))
	writeLenPrefixed(&buf, []byte(b.ProviderID))
	writeLenPrefixed(&buf, []byte(b.KeyRef))
	writeLenPrefixed(&buf, []byte(b.keyWrapAlgorithm))
	writeLenPrefixed(&buf, []byte(b.contentAlgorithm))
	writeLenPrefixed(&buf, b.WrappedDEK)
	return buf.Bytes()
}

// buildTenantDatabaseAAD binds one database payload to its bundle, tenant and
// name.
func buildTenantDatabaseAAD(bundleID, tenantID, database string, formatVersion uint32) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte("qrdb-tenant-bundle-database"))
	writeLenPrefixed(&buf, binary.BigEndian.AppendUint32(nil, formatVersion))
	writeLenPrefixed(&buf, []byte(bundleID))
	writeLenPrefixed(&buf, []byte(tenantID))
	writeLenPrefixed(&buf, []byte(database))
	return buf.Bytes()
}

// keyWrapAlgorithmNamer is implemented by a key-wrap provider that names the
// algorithm it wraps a data key with.
type keyWrapAlgorithmNamer interface {
	KeyWrapAlgorithm() string
}

// keyWrapAlgorithmOf names the algorithm p wraps a data key with. It is empty
// for a provider that does not name one.
func keyWrapAlgorithmOf(p keywrap.Provider) string {
	switch p := p.(type) {
	case keyWrapAlgorithmNamer:
		return p.KeyWrapAlgorithm()
	case *keywrap.SoftwareProvider:
		return dek.Algorithm
	}
	return ""
}

// tenantBundleEnvelope is the envelope a bundle is sealed in, with the name of
// the algorithm its data key is wrapped with.
type tenantBundleEnvelope struct {
	*envelopeSetup
	keyWrapAlgorithm string
}

// newTenantBundleEnvelope names the algorithm provider wrapped env's data key
// with. It refuses a provider that does not name one.
func newTenantBundleEnvelope(env *envelopeSetup, provider keywrap.Provider) (*tenantBundleEnvelope, error) {
	name := keyWrapAlgorithmOf(provider)
	if name == "" {
		return nil, &TenantBundleAlgorithmError{Use: tenantBundleKeyWrapUse}
	}
	return &tenantBundleEnvelope{envelopeSetup: env, keyWrapAlgorithm: name}, nil
}

// checkTenantBundleAlgorithms refuses b when it names a content encryption
// this build does not have, or a key wrap that is not the one its key-wrap
// provider uses on this deployment. The provider is not asked to unwrap
// anything.
func (s *BackupService) checkTenantBundleAlgorithms(b *TenantBundle) error {
	if b.contentAlgorithm != tenantBundleContentAlgorithm {
		return &TenantBundleAlgorithmError{BundleID: b.BundleID, Use: tenantBundleContentUse, Algorithm: b.contentAlgorithm}
	}
	provider, err := keywrap.Lookup(s.keyWrapRegistry(), b.ProviderID)
	if err != nil {
		return wrapKeyWrapLookupError(err, b.BundleID)
	}
	if b.keyWrapAlgorithm == "" || b.keyWrapAlgorithm != keyWrapAlgorithmOf(provider) {
		return &TenantBundleAlgorithmError{BundleID: b.BundleID, Use: tenantBundleKeyWrapUse, Algorithm: b.keyWrapAlgorithm}
	}
	return nil
}

// tenantKeyEnvelope wraps a fresh bundle data key under the tenant's own
// key-encryption key, resolved through src. It refuses a tenant whose key
// cannot be resolved, and a requested reference wantRef that is not that key's.
func tenantKeyEnvelope(ctx context.Context, src tenantExportKeySource, tenantID, wantRef string) (*tenantBundleEnvelope, error) {
	provider, keyRef, err := src.tenantExportKey(ctx, tenantID)
	if err != nil || provider == nil || keyRef != wantRef {
		return nil, &TenantExportStrictKeyError{TenantID: tenantID, Err: err}
	}
	dek := make([]byte, dekLength)
	if _, err := io.ReadFull(rand.Reader, dek); err != nil {
		return nil, &BackupCreateError{Err: err}
	}
	defer secure.Wipe(dek)
	gcm, err := newShardGCM(dek)
	if err != nil {
		return nil, &BackupCreateError{Err: err}
	}
	wrappedDEK, err := provider.Wrap(ctx, keyRef, dek)
	if err != nil {
		return nil, &BackupDecryptionFailedError{Err: err}
	}
	env := &envelopeSetup{gcm: gcm, providerID: provider.ProviderID(), keyRef: keyRef, wrappedDEK: wrappedDEK}
	return newTenantBundleEnvelope(env, provider)
}

// tenantExportEnvelope returns the envelope an export is sealed in. A strict
// tenant's is wrapped under the tenant's own key or refused; the caller's
// provider is never consulted for it.
func (s *BackupService) tenantExportEnvelope(ctx context.Context, src TenantDatabaseSource, opts ExportTenantOptions) (*tenantBundleEnvelope, error) {
	strict, err := src.TenantExportStrict(ctx, opts.TenantID)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	if !strict {
		env, err := s.prepareEnvelope(ctx, BackupOptions{KeyProviderID: opts.KeyProviderID, KeyRef: opts.KeyRef})
		if err != nil {
			return nil, err
		}
		provider, err := keywrap.Lookup(s.keyWrapRegistry(), env.providerID)
		if err != nil {
			return nil, wrapKeyWrapLookupError(err, "")
		}
		return newTenantBundleEnvelope(env, provider)
	}
	keySrc, ok := src.(tenantExportKeySource)
	if !ok {
		return nil, &TenantExportStrictKeyError{TenantID: opts.TenantID}
	}
	return tenantKeyEnvelope(ctx, keySrc, opts.TenantID, opts.KeyRef)
}

// ExportTenant seals every database src lists for opts.TenantID into one
// signed bundle. Every refusal of the options, the signing key and the sealing
// key comes before any of the tenant's data is read.
func (s *BackupService) ExportTenant(ctx context.Context, src TenantDatabaseSource, opts ExportTenantOptions) (*TenantExportResult, error) {
	if opts.TenantID == "" {
		return nil, &TenantExportEmptyTenantError{}
	}
	if opts.KeyRef == "" {
		return nil, &TenantExportKeyRequiredError{}
	}
	if s.bundleSigner == nil {
		return nil, &TenantExportSigningKeyRequiredError{}
	}
	env, err := s.tenantExportEnvelope(ctx, src, opts)
	if err != nil {
		return nil, err
	}

	listed, err := src.ListTenantDatabases(ctx, opts.TenantID)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	names := append([]string(nil), listed...)
	sort.Strings(names)

	bundle := &TenantBundle{
		FormatVersion:    tenantBundleFormatVersion,
		BundleID:         s.idGen(),
		TenantID:         opts.TenantID,
		ProviderID:       env.providerID,
		KeyRef:           env.keyRef,
		keyWrapAlgorithm: env.keyWrapAlgorithm,
		contentAlgorithm: tenantBundleContentAlgorithm,
		WrappedDEK:       env.wrappedDEK,
	}
	manifest := &tenantBundleManifest{
		FormatVersion:   bundle.FormatVersion,
		Algorithm:       bundle.contentAlgorithm,
		BundleID:        bundle.BundleID,
		TenantID:        opts.TenantID,
		TenantName:      opts.TenantName,
		SourceIsolation: string(opts.Isolation),
		ProviderID:      bundle.ProviderID,
		KeyRef:          bundle.KeyRef,
		Databases:       make([]tenantBundleDatabase, 0, len(names)),
	}
	for i, name := range names {
		if i > 0 && name == names[i-1] {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: name, Err: errTenantDatabaseListedTwice}
		}
		if err := ctx.Err(); err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
		}
		data, err := src.SnapshotTenantDatabase(ctx, opts.TenantID, name)
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: name, Err: err}
		}
		stored, err := encryptShard(env.gcm, buildTenantDatabaseAAD(bundle.BundleID, opts.TenantID, name, bundle.FormatVersion), data)
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: name, Err: err}
		}
		bundle.Databases = append(bundle.Databases, tenantBundleEntry{Name: name, Stored: stored})
		manifest.Databases = append(manifest.Databases, tenantBundleDatabase{Name: name, Digest: shardDigest(stored)})
	}

	plain, err := json.Marshal(manifest)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	bundle.SealedManifest, err = encryptShard(env.gcm, buildTenantManifestAAD(bundle), plain)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	bundle.SignerPublicKey = s.bundleSigner.PublicKey()
	bundle.Signature, err = s.bundleSigner.sign(buildTenantBundleSignedMessage(bundle))
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}

	encoded, err := EncodeTenantBundle(bundle)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	return &TenantExportResult{BundleID: bundle.BundleID, Databases: names, Bundle: encoded}, nil
}

// ImportTenant authenticates opts.Bundle in full and only then creates the
// tenant on opts.Isolation through dst and restores each database. An import
// that fails once its restore has started returns
// *TenantImportIncompleteError and removes nothing.
func (s *BackupService) ImportTenant(ctx context.Context, dst TenantImportTarget, opts ImportTenantOptions) (*TenantImportResult, error) {
	if !validImportIsolation(opts.Isolation) {
		return nil, &TenantImportIsolationError{Isolation: opts.Isolation}
	}
	bundle, err := DecodeTenantBundle(opts.Bundle)
	if err != nil {
		return nil, err
	}
	manifest, plaintexts, err := s.openTenantBundle(ctx, bundle, opts.DecryptionKeyRef)
	if err != nil {
		return nil, err
	}

	run := &tenantRestoreRun{dst: dst, manifest: manifest, plaintexts: plaintexts}
	created, err := dst.CreateImportedTenant(ctx, manifest.TenantID, manifest.TenantName, opts.Isolation, opts.FirstAdmin, run.restore)
	if err := run.outcome(err); err != nil {
		return nil, err
	}
	result := &TenantImportResult{
		BundleID:  bundle.BundleID,
		TenantID:  manifest.TenantID,
		Isolation: opts.Isolation,
		Databases: make([]string, 0, len(manifest.Databases)),
	}
	for _, db := range manifest.Databases {
		result.Databases = append(result.Databases, db.Name)
	}
	if created != nil && created.Admin.Username != "" {
		admin := created.Admin
		result.Admin = &admin
		result.SO = created.SO
	}
	return result, nil
}

// tenantRestoreRun restores a verified bundle's databases and remembers how
// far it came, so the import's outcome does not depend on what the target
// makes of a restore's error.
type tenantRestoreRun struct {
	dst        TenantImportTarget
	manifest   *tenantBundleManifest
	plaintexts map[string][]byte

	started  bool
	database string // the database whose restore failed
	err      error
}

// restore writes every database of the manifest, and stops at the first
// failure.
func (r *tenantRestoreRun) restore(ctx context.Context) error {
	r.started = true
	for _, db := range r.manifest.Databases {
		if r.err = ctx.Err(); r.err != nil {
			return r.err
		}
		if r.err = r.dst.RestoreTenantDatabase(ctx, r.manifest.TenantID, db.Name, r.plaintexts[db.Name]); r.err != nil {
			r.database = db.Name
			return r.err
		}
	}
	return nil
}

// outcome is the import's error, given what the target's create returned.
func (r *tenantRestoreRun) outcome(createErr error) error {
	var incomplete *TenantImportIncompleteError
	switch {
	case createErr == nil && r.started && r.err == nil:
		return nil
	case errors.As(createErr, &incomplete):
		return createErr
	case createErr != nil && !r.started:
		return &TenantImportError{TenantID: r.manifest.TenantID, Err: createErr}
	case createErr == nil && !r.started:
		createErr = errTenantRestoreSkipped
	case r.err != nil && !errors.Is(createErr, r.err):
		// The target dropped the restore's error, or put its own in place.
		createErr = errors.Join(r.err, createErr)
	}
	return &TenantImportIncompleteError{TenantID: r.manifest.TenantID, Database: r.database, Err: createErr}
}

// openTenantBundle authenticates b against the trust set, refuses an algorithm
// this deployment does not allow, unwraps its data key, opens the manifest,
// checks the exact database set, and verifies and decrypts every database.
// Nothing is written.
func (s *BackupService) openTenantBundle(ctx context.Context, b *TenantBundle, keyRefOverride string) (*tenantBundleManifest, map[string][]byte, error) {
	if b.FormatVersion != tenantBundleFormatVersion {
		return nil, nil, &TenantBundleVersionError{FormatVersion: b.FormatVersion}
	}
	// The signer is checked first: a bundle from outside the trust set never
	// reaches the key-wrap provider.
	if err := s.checkTenantBundleSignature(b); err != nil {
		return nil, nil, err
	}
	if err := s.checkTenantBundleAlgorithms(b); err != nil {
		return nil, nil, err
	}
	gcm, err := s.resolveDEK(ctx, &backupEntry{
		info:     BackupInfo{ID: b.BundleID},
		envelope: &BackupEnvelope{FormatVersion: envelopeFormatVersion, ProviderID: b.ProviderID, KeyRef: b.KeyRef, WrappedDEK: b.WrappedDEK},
	}, keyRefOverride)
	if err != nil {
		return nil, nil, err
	}

	tampered := &TenantBundleTamperedError{BundleID: b.BundleID}
	plain, err := decryptShard(gcm, buildTenantManifestAAD(b), b.SealedManifest)
	if err != nil {
		return nil, nil, tampered
	}
	var manifest tenantBundleManifest
	if err := json.Unmarshal(plain, &manifest); err != nil {
		return nil, nil, tampered
	}
	if manifest.FormatVersion != b.FormatVersion || manifest.Algorithm != b.contentAlgorithm ||
		manifest.BundleID != b.BundleID || manifest.TenantID != b.TenantID ||
		manifest.ProviderID != b.ProviderID || manifest.KeyRef != b.KeyRef ||
		len(manifest.Databases) != len(b.Databases) {
		return nil, nil, tampered
	}

	plaintexts := make(map[string][]byte, len(b.Databases))
	for i, entry := range b.Databases {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		want := manifest.Databases[i]
		if entry.Name != want.Name || shardDigest(entry.Stored) != want.Digest {
			return nil, nil, &TenantBundleTamperedError{BundleID: b.BundleID, Database: entry.Name}
		}
		data, err := decryptShard(gcm, buildTenantDatabaseAAD(b.BundleID, b.TenantID, entry.Name, b.FormatVersion), entry.Stored)
		if err != nil {
			return nil, nil, &TenantBundleTamperedError{BundleID: b.BundleID, Database: entry.Name}
		}
		plaintexts[entry.Name] = data
	}
	return &manifest, plaintexts, nil
}

// EncodeTenantBundle frames b as the magic, then length-prefixed fields
// (format version, bundle ID, tenant ID, provider ID, key reference, key-wrap
// algorithm, content algorithm, wrapped data key, sealed manifest, signer
// public key, signature, database count) and each database's name and stored bytes. The framing is canonical: a bundle
// has one encoding, and DecodeTenantBundle refuses trailing bytes. A field over
// the length prefix's limit is refused.
func EncodeTenantBundle(b *TenantBundle) ([]byte, error) {
	if err := checkTenantBundleFields(b); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteString(tenantBundleMagic)
	writeLenPrefixed(&buf, binary.BigEndian.AppendUint32(nil, b.FormatVersion))
	writeLenPrefixed(&buf, []byte(b.BundleID))
	writeLenPrefixed(&buf, []byte(b.TenantID))
	writeLenPrefixed(&buf, []byte(b.ProviderID))
	writeLenPrefixed(&buf, []byte(b.KeyRef))
	writeLenPrefixed(&buf, []byte(b.keyWrapAlgorithm))
	writeLenPrefixed(&buf, []byte(b.contentAlgorithm))
	writeLenPrefixed(&buf, b.WrappedDEK)
	writeLenPrefixed(&buf, b.SealedManifest)
	writeLenPrefixed(&buf, b.SignerPublicKey)
	writeLenPrefixed(&buf, b.Signature)
	writeLenPrefixed(&buf, binary.BigEndian.AppendUint32(nil, uint32(len(b.Databases))))
	for _, db := range b.Databases {
		writeLenPrefixed(&buf, []byte(db.Name))
		writeLenPrefixed(&buf, db.Stored)
	}
	return buf.Bytes(), nil
}

// checkTenantBundleFields refuses a bundle with a field, or a database count,
// a 4-byte length prefix cannot frame.
func checkTenantBundleFields(b *TenantBundle) error {
	if uint64(len(b.Databases)) > maxLenPrefixedField {
		return &LenPrefixedFieldTooLargeError{Field: "database count", Size: uint64(len(b.Databases))}
	}
	fields := []struct {
		name string
		data []byte
	}{
		{"bundle id", []byte(b.BundleID)},
		{"tenant id", []byte(b.TenantID)},
		{"provider id", []byte(b.ProviderID)},
		{"key ref", []byte(b.KeyRef)},
		{"key wrap algorithm", []byte(b.keyWrapAlgorithm)},
		{"content algorithm", []byte(b.contentAlgorithm)},
		{"wrapped key", b.WrappedDEK},
		{"manifest", b.SealedManifest},
		{"signer public key", b.SignerPublicKey},
		{"signature", b.Signature},
	}
	for _, f := range fields {
		if err := lenPrefixedFits(f.name, f.data); err != nil {
			return err
		}
	}
	for _, db := range b.Databases {
		if err := lenPrefixedFits("database name", []byte(db.Name)); err != nil {
			return err
		}
		if err := lenPrefixedFits("database "+db.Name, db.Stored); err != nil {
			return err
		}
	}
	return nil
}

// tenantBundleReader reads EncodeTenantBundle's framing. The first refusal
// sticks.
type tenantBundleReader struct {
	data []byte
	err  error
}

func (r *tenantBundleReader) field(what string) []byte {
	if r.err != nil {
		return nil
	}
	if len(r.data) < 4 {
		r.err = &TenantBundleMalformedError{Reason: "truncated before " + what}
		return nil
	}
	n := uint64(binary.BigEndian.Uint32(r.data))
	rest := r.data[4:]
	if n > uint64(len(rest)) {
		r.err = &TenantBundleMalformedError{Reason: "truncated in " + what}
		return nil
	}
	r.data = rest[n:]
	return rest[:n:n]
}

func (r *tenantBundleReader) uint32Field(what string) uint32 {
	f := r.field(what)
	if r.err != nil {
		return 0
	}
	if len(f) != 4 {
		r.err = &TenantBundleMalformedError{Reason: what + " is not 4 bytes"}
		return 0
	}
	return binary.BigEndian.Uint32(f)
}

// DecodeTenantBundle parses an encoded bundle's framing. It authenticates
// nothing: ImportTenant does that before trusting any field. The bundle's byte
// fields share data's memory.
func DecodeTenantBundle(data []byte) (*TenantBundle, error) {
	framed, ok := bytes.CutPrefix(data, []byte(tenantBundleMagic))
	if !ok {
		return nil, &TenantBundleMalformedError{Reason: "not a tenant bundle"}
	}
	r := &tenantBundleReader{data: framed}
	b := &TenantBundle{
		FormatVersion:    r.uint32Field("format version"),
		BundleID:         string(r.field("bundle id")),
		TenantID:         string(r.field("tenant id")),
		ProviderID:       string(r.field("provider id")),
		KeyRef:           string(r.field("key ref")),
		keyWrapAlgorithm: string(r.field("key wrap algorithm")),
		contentAlgorithm: string(r.field("content algorithm")),
		WrappedDEK:       r.field("wrapped key"),
		SealedManifest:   r.field("manifest"),
		SignerPublicKey:  r.field("signer public key"),
		Signature:        r.field("signature"),
	}
	count := r.uint32Field("database count")
	if r.err != nil {
		return nil, r.err
	}
	// Nothing is sized from the count: it is unverified, and an entry costs
	// more in memory than its framing. A count over the entries present ends
	// at the first missing one.
	seen := make(map[string]struct{})
	for range count {
		name := string(r.field("a database name"))
		stored := r.field("a database")
		if r.err != nil {
			return nil, r.err
		}
		if _, dup := seen[name]; dup {
			return nil, &TenantBundleMalformedError{Reason: "a database appears twice"}
		}
		seen[name] = struct{}{}
		b.Databases = append(b.Databases, tenantBundleEntry{Name: name, Stored: stored})
	}
	if len(r.data) != 0 {
		return nil, &TenantBundleMalformedError{Reason: strconv.Itoa(len(r.data)) + " trailing bytes"}
	}
	return b, nil
}
