package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/jeremyhahn/go-qrdb/pkg/keywrap"
	"github.com/jeremyhahn/go-qrdb/pkg/secure"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// Tenant export and import (SPEC row tenant-export-import).
//
// ExportTenant writes every database a tenant owns into ONE bundle, sealed
// with the same envelope the shard backup uses (prepareEnvelope,
// encryptShard, sealManifest): a fresh per-bundle DEK wrapped under a KEK a
// keywrap.Provider names, each database's snapshot encrypted under that DEK
// with AAD binding it to the bundle, the tenant and the database name, and
// a manifest naming each database and the SHA-256 digest of its stored
// bytes, sealed under the DEK. The manifest's AEAD tag is bound (through
// its AAD) to every header field of the bundle, including the wrapped DEK,
// and the manifest's digests cover every database payload, so no byte of
// an encoded bundle can change without ImportTenant refusing it. The
// exporting deployment then signs the manifest, AAD included, with its
// hybrid ML-DSA-65 + Ed25519 key (tenant_bundle_signing.go), and
// ImportTenant accepts only a bundle whose signer is in the importing
// deployment's trust set. A bundle is never plaintext and there is no
// option for one: a tenant's data leaves only under a key the caller names
// (DS-11434: a tenant backup stays under the tenant key, never plaintext).
//
// ImportTenant verifies the whole bundle -- framing, format version, DEK
// unwrap, manifest, the exact database set, and every database's digest
// and AEAD tag -- BEFORE it creates the tenant or writes any database, so
// a tampered or truncated bundle writes nothing.

// tenantBundleFormatVersion is the encoded bundle's format version.
const tenantBundleFormatVersion uint32 = 1

// tenantBundleMagic opens every encoded tenant bundle.
const tenantBundleMagic = "QRDB-TENANT-BUNDLE"

// TenantDatabaseSource reads a tenant's databases for ExportTenant.
type TenantDatabaseSource interface {
	// ListTenantDatabases returns the names of every database tenantID owns.
	ListTenantDatabases(ctx context.Context, tenantID string) ([]string, error)
	// SnapshotTenantDatabase returns a point-in-time snapshot of one of
	// tenantID's databases.
	SnapshotTenantDatabase(ctx context.Context, tenantID, database string) ([]byte, error)
}

// TenantImportTarget writes an imported tenant for ImportTenant.
type TenantImportTarget interface {
	// CreateImportedTenant creates the tenant on the given isolation rung
	// with its first admin, named by firstAdmin exactly as a tenant create
	// names it (OnboardTenantRequest; its ID, Name and IsolationType are
	// the import's), and runs restore while the tenant is still
	// provisioning: the tenant becomes active only once restore returns
	// nil. When restore fails, the create is undone (never deleted, which
	// would retire the tenant ID) and its error returned. It refuses,
	// before creating anything, a deployment that cannot undo a create.
	// It returns the create's answer; one whose Admin names no username
	// reports no admin.
	CreateImportedTenant(ctx context.Context, tenantID, name string, isolation tenant.IsolationType, firstAdmin *OnboardTenantRequest, restore func(ctx context.Context) error) (*OnboardTenantResult, error)
	// RestoreTenantDatabase writes one database's snapshot into the
	// tenant being created. A restore that fails undoes what it wrote.
	RestoreTenantDatabase(ctx context.Context, tenantID, database string, data []byte) error
	// DropImportedDatabases drops the named databases, the ones this
	// import's restores created, and no other database of the tenant.
	DropImportedDatabases(ctx context.Context, tenantID string, databases []string) error
}

// ExportTenantOptions selects the tenant and the key a bundle is sealed under.
type ExportTenantOptions struct {
	TenantID   string
	TenantName string
	// Isolation is the tenant's isolation rung on the source deployment,
	// recorded in the manifest for the importer's information.
	Isolation tenant.IsolationType
	// KeyProviderID names the keywrap.Provider that wraps the bundle DEK;
	// defaults to keywrap.SoftwareProviderID.
	KeyProviderID string
	// KeyRef is the KEK reference the provider resolves (the tenant's
	// key). Required: a tenant bundle is never plaintext.
	KeyRef string
}

// TenantExportResult is what ExportTenant returns.
type TenantExportResult struct {
	BundleID  string
	Databases []string // sorted
	// Bundle is the encoded, sealed bundle (DecodeTenantBundle reads it).
	Bundle []byte
}

// ImportTenantOptions selects the bundle and the isolation rung the
// imported tenant is created on.
type ImportTenantOptions struct {
	Bundle []byte
	// Isolation is the rung the tenant is created on: one of
	// tenant.IsolationPrefix, IsolationBarrier, IsolationVolume or
	// IsolationRaft. Required.
	Isolation tenant.IsolationType
	// DecryptionKeyRef overrides the bundle's recorded KeyRef (the key
	// has another name on the importing deployment). The provider is
	// always the one the bundle names.
	DecryptionKeyRef string
	// FirstAdmin names the imported tenant's first admin, with the same
	// input a tenant create takes (OnboardTenantRequest: AdminUsername,
	// one of AdminCSRPEM and AdminCertPEM, AdminChainPEM, TrustAnchorsPEM,
	// the optional SO, BarrierAutoUnseal and VolumePool). Its ID, Name and
	// IsolationType are ignored: the bundle names the tenant and Isolation
	// its rung. Nothing about the admin is read from the bundle.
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
	FormatVersion  uint32
	BundleID       string
	TenantID       string
	ProviderID     string
	KeyRef         string
	WrappedDEK     []byte
	SealedManifest []byte
	// SignerPublicKey is the exporting deployment's hybrid public key and
	// Signature its signature over buildTenantBundleSignedMessage.
	SignerPublicKey []byte
	Signature       []byte
	Databases       []tenantBundleEntry
}

// TenantExportKeyRequiredError refuses an export with no KEK reference.
type TenantExportKeyRequiredError struct{}

func (e *TenantExportKeyRequiredError) Error() string {
	return "service: a tenant export needs a key reference: a tenant bundle is never plaintext"
}

// tenantExportPolicySource is a TenantDatabaseSource that answers
// whether a tenant's export is bound by strict isolation.
// TenantTransferStore implements it.
type tenantExportPolicySource interface {
	TenantExportStrict(ctx context.Context, tenantID string) (bool, error)
}

// tenantOwnKeyRef is the reference of a tenant's own key-encryption key:
// the tenant ID, the reference the tenant's DEK keyring wraps under
// (dek.Keyring's default key reference).
func tenantOwnKeyRef(tenantID string) string {
	return tenantID
}

// tenantExportKeySource is a TenantDatabaseSource that resolves a tenant's
// own key-encryption key: the key-wrap provider and key reference the
// tenant's DEK keyring wraps its current version under. A strict tenant's
// bundle DEK is wrapped through it, never through a provider the caller
// names, so a key file of the tenant's name in another key directory (the
// backup key directory) never seals it. TenantTransferStore implements it.
type tenantExportKeySource interface {
	tenantExportKey(ctx context.Context, tenantID string) (keywrap.Provider, string, error)
}

// tenantKeyEnvelope wraps a fresh bundle DEK under the tenant's own
// key-encryption key, resolved through src. An export whose binding to
// that key cannot be established is refused.
func tenantKeyEnvelope(ctx context.Context, src tenantExportKeySource, tenantID string) (*envelopeSetup, error) {
	provider, keyRef, err := src.tenantExportKey(ctx, tenantID)
	if err != nil || provider == nil || keyRef != tenantOwnKeyRef(tenantID) {
		return nil, &TenantExportStrictKeyError{TenantID: tenantID}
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
	return &envelopeSetup{
		gcm:        gcm,
		providerID: provider.ProviderID(),
		keyRef:     keyRef,
		wrappedDEK: wrappedDEK,
	}, nil
}

// TenantExportStrictKeyError refuses the export of a strict tenant (its
// effective isolation policy is strict) sealed under a key that is not
// the tenant's own: a strict tenant's bundle stays encrypted under the
// tenant's key, never under an operator's (DS-11434). The tenant's own
// key is the key-encryption key its DEK keyring wraps under, referenced
// by the tenant ID. The key reference the caller gave is not repeated.
type TenantExportStrictKeyError struct {
	TenantID string
}

func (e *TenantExportStrictKeyError) Error() string {
	return "service: tenant " + e.TenantID + " is strictly isolated: its export must be sealed under the tenant's own key (key reference " +
		e.TenantID + "), never an operator's"
}

// TenantExportEmptyTenantError refuses an export with no tenant ID.
type TenantExportEmptyTenantError struct{}

func (e *TenantExportEmptyTenantError) Error() string {
	return "service: a tenant export needs a tenant id"
}

// TenantExportError wraps a failure reading the tenant's databases.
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

// TenantBundleMalformedError refuses a bundle whose framing does not
// decode: truncated, trailing bytes, a bad magic, or a duplicate database.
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
// manifest does not open, disagrees with the bundle header, or a database
// is missing, extra, or fails its digest or AEAD tag. "Wrong key" and
// "tampered" are deliberately not told apart beyond this.
type TenantBundleTamperedError struct {
	BundleID string
	Database string
}

func (e *TenantBundleTamperedError) Error() string {
	msg := "service: tenant bundle " + e.BundleID + " failed to authenticate"
	if e.Database != "" {
		msg += " at database " + e.Database
	}
	return msg
}

// TenantImportIsolationError refuses an import onto a rung that does not exist.
type TenantImportIsolationError struct {
	Isolation tenant.IsolationType
}

func (e *TenantImportIsolationError) Error() string {
	return "service: tenant import needs an isolation rung (prefix, barrier, volume or raft), got " + strconv.Quote(string(e.Isolation))
}

// TenantImportError wraps an operational failure writing a verified bundle.
type TenantImportError struct {
	TenantID string
	Database string
	Err      error
}

func (e *TenantImportError) Error() string {
	msg := "service: import of tenant " + e.TenantID
	if e.Database != "" {
		msg += " database " + e.Database
	}
	return msg + " failed: " + e.Err.Error()
}

func (e *TenantImportError) Unwrap() error { return e.Err }

// TenantImportRollbackError reports that undoing a failed import failed
// too, so part of the tenant may remain on the target. ImportTenant joins
// it to the error that made the import fail.
type TenantImportRollbackError struct {
	TenantID string
	Err      error
}

func (e *TenantImportRollbackError) Error() string {
	return "service: undoing the failed import of tenant " + e.TenantID + " failed: " + e.Err.Error()
}

func (e *TenantImportRollbackError) Unwrap() error { return e.Err }

// TenantImportUndoUnavailableError refuses an import onto a target whose
// tenant service cannot undo a create. A failed import is rolled back by
// that undo, which leaves the tenant ID free for a retry; deleting the
// tenant instead would retire the ID, so nothing is created at all.
type TenantImportUndoUnavailableError struct {
	TenantID string
	// Err is why the undo is unavailable, when the service said.
	Err error
}

func (e *TenantImportUndoUnavailableError) Error() string {
	msg := "service: import of tenant " + e.TenantID + " refused: the target's tenant service cannot undo a create, so a failed import could not be rolled back"
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *TenantImportUndoUnavailableError) Unwrap() error { return e.Err }

// TenantImportRestoreSkippedError reports that the target's onboarding
// activated the tenant without running the import's restore. The create
// was undone.
type TenantImportRestoreSkippedError struct {
	TenantID string
}

func (e *TenantImportRestoreSkippedError) Error() string {
	return "service: import of tenant " + e.TenantID + " refused: the onboarding activated the tenant without restoring its databases"
}

// TenantImportSelfManagedBarrierError refuses, before anything is created,
// an import onto a dedicated rung (barrier, volume, raft) whose barrier
// would be self-managed. Such a barrier is created sealed and
// uninitialised, so the bundle could not be restored into it until the
// tenant admin initialises it with their own unseal material. That needs a
// staged import (create the tenant and return its first-admin credential,
// then restore after the admin initialises the barrier), which is not
// offered: import with barrier auto-unseal instead.
type TenantImportSelfManagedBarrierError struct {
	TenantID  string
	Isolation tenant.IsolationType
}

func (e *TenantImportSelfManagedBarrierError) Error() string {
	return "service: import of tenant " + e.TenantID + " onto " + string(e.Isolation) +
		" isolation refused: a self-managed barrier is sealed until its admin initialises it, which needs a staged import" +
		" (create, initialise the barrier, then restore) that is not supported; import with barrier auto-unseal"
}

// dedicatedIsolation reports whether iso gives a tenant its own barrier.
func dedicatedIsolation(iso tenant.IsolationType) bool {
	switch iso {
	case tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft:
		return true
	}
	return false
}

// validImportIsolation reports whether iso is a rung of the tenant model.
func validImportIsolation(iso tenant.IsolationType) bool {
	switch iso {
	case tenant.IsolationPrefix, tenant.IsolationBarrier, tenant.IsolationVolume, tenant.IsolationRaft:
		return true
	}
	return false
}

// buildTenantManifestAAD binds the sealed manifest to every header field
// of the bundle, the wrapped DEK included.
func buildTenantManifestAAD(b *TenantBundle) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte("qrdb-tenant-bundle-manifest"))
	var versionBuf [4]byte
	binary.BigEndian.PutUint32(versionBuf[:], b.FormatVersion)
	writeLenPrefixed(&buf, versionBuf[:])
	writeLenPrefixed(&buf, []byte(b.BundleID))
	writeLenPrefixed(&buf, []byte(b.TenantID))
	writeLenPrefixed(&buf, []byte(b.ProviderID))
	writeLenPrefixed(&buf, []byte(b.KeyRef))
	writeLenPrefixed(&buf, b.WrappedDEK)
	return buf.Bytes()
}

// buildTenantDatabaseAAD binds one database payload to its bundle, tenant
// and name.
func buildTenantDatabaseAAD(bundleID, tenantID, database string, formatVersion uint32) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte("qrdb-tenant-bundle-database"))
	var versionBuf [4]byte
	binary.BigEndian.PutUint32(versionBuf[:], formatVersion)
	writeLenPrefixed(&buf, versionBuf[:])
	writeLenPrefixed(&buf, []byte(bundleID))
	writeLenPrefixed(&buf, []byte(tenantID))
	writeLenPrefixed(&buf, []byte(database))
	return buf.Bytes()
}

// ExportTenant seals every database src lists for opts.TenantID into one
// bundle (see the package comment above for the format).
func (s *BackupService) ExportTenant(ctx context.Context, src TenantDatabaseSource, opts ExportTenantOptions) (*TenantExportResult, error) {
	if opts.TenantID == "" {
		return nil, &TenantExportEmptyTenantError{}
	}
	if opts.KeyRef == "" {
		return nil, &TenantExportKeyRequiredError{}
	}
	// A node without a signing key cannot export at all; this reads no
	// data and uses no key, so it runs before the tenant lookup.
	if s.bundleSigner == nil {
		return nil, &TenantExportSigningKeyRequiredError{}
	}
	// A strict tenant's bundle is sealed under the tenant's own key or not
	// at all, decided before any key is used or any data read. The key is
	// the one the tenant's DEK keyring wraps under, resolved through src;
	// the caller's provider and key directory are never consulted for it.
	strict := false
	if policy, ok := src.(tenantExportPolicySource); ok {
		var err error
		strict, err = policy.TenantExportStrict(ctx, opts.TenantID)
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
		}
	}
	var env *envelopeSetup
	if strict {
		keySrc, ok := src.(tenantExportKeySource)
		if !ok || opts.KeyRef != tenantOwnKeyRef(opts.TenantID) {
			return nil, &TenantExportStrictKeyError{TenantID: opts.TenantID}
		}
		sealed, err := tenantKeyEnvelope(ctx, keySrc, opts.TenantID)
		if err != nil {
			return nil, err
		}
		env = sealed
	} else {
		sealed, err := s.prepareEnvelope(ctx, BackupOptions{KeyProviderID: opts.KeyProviderID, KeyRef: opts.KeyRef})
		if err != nil {
			return nil, err
		}
		env = sealed
	}

	names, err := src.ListTenantDatabases(ctx, opts.TenantID)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	names = append([]string(nil), names...)
	sort.Strings(names)
	for i := 1; i < len(names); i++ {
		if names[i] == names[i-1] {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: names[i], Err: errors.New("database listed twice")}
		}
	}

	bundle := &TenantBundle{
		FormatVersion: tenantBundleFormatVersion,
		BundleID:      s.idGen(),
		TenantID:      opts.TenantID,
		ProviderID:    env.providerID,
		KeyRef:        env.keyRef,
		WrappedDEK:    env.wrappedDEK,
	}
	manifest := &tenantBundleManifest{
		FormatVersion:   bundle.FormatVersion,
		Algorithm:       manifestAlgorithm,
		BundleID:        bundle.BundleID,
		TenantID:        opts.TenantID,
		TenantName:      opts.TenantName,
		SourceIsolation: string(opts.Isolation),
		ProviderID:      bundle.ProviderID,
		KeyRef:          bundle.KeyRef,
		Databases:       make([]tenantBundleDatabase, 0, len(names)),
	}
	for _, name := range names {
		if err := ctx.Err(); err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
		}
		data, err := src.SnapshotTenantDatabase(ctx, opts.TenantID, name)
		if err != nil {
			return nil, &TenantExportError{TenantID: opts.TenantID, Database: name, Err: err}
		}
		aad := buildTenantDatabaseAAD(bundle.BundleID, opts.TenantID, name, bundle.FormatVersion)
		stored, err := encryptShard(env.gcm, aad, data)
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
	sealed, err := encryptShard(env.gcm, buildTenantManifestAAD(bundle), plain)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	bundle.SealedManifest = sealed
	bundle.SignerPublicKey = s.bundleSigner.PublicKey()
	sig, err := s.bundleSigner.sign(buildTenantBundleSignedMessage(bundle))
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	bundle.Signature = sig

	encoded, err := EncodeTenantBundle(bundle)
	if err != nil {
		return nil, &TenantExportError{TenantID: opts.TenantID, Err: err}
	}
	return &TenantExportResult{
		BundleID:  bundle.BundleID,
		Databases: names,
		Bundle:    encoded,
	}, nil
}

// ImportTenant authenticates opts.Bundle in full and only then creates the
// tenant on opts.Isolation through dst and writes each database.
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

	// The tenant's default database is restored last: it has no catalog
	// record to drop, so no restore may fail after it wrote its keys.
	order := make([]string, 0, len(manifest.Databases))
	implicit := false
	for _, db := range manifest.Databases {
		if db.Name == tenant.DefaultDatabase {
			implicit = true
			continue
		}
		order = append(order, db.Name)
	}
	if implicit {
		order = append(order, tenant.DefaultDatabase)
	}
	var restored []string
	restore := func(rctx context.Context) error {
		created := make([]string, 0, len(order))
		undo := func(database string, cause error) error {
			// The rollback runs even when ctx is what failed.
			if rbErr := dst.DropImportedDatabases(context.WithoutCancel(rctx), manifest.TenantID, created); rbErr != nil {
				cause = errors.Join(cause, &TenantImportRollbackError{TenantID: manifest.TenantID, Err: rbErr})
			}
			return &TenantImportError{TenantID: manifest.TenantID, Database: database, Err: cause}
		}
		for _, name := range order {
			if err := rctx.Err(); err != nil {
				return undo("", err)
			}
			if err := dst.RestoreTenantDatabase(rctx, manifest.TenantID, name, plaintexts[name]); err != nil {
				return undo(name, err)
			}
			created = append(created, name)
		}
		restored = created
		return nil
	}
	created, err := dst.CreateImportedTenant(ctx, manifest.TenantID, manifest.TenantName, opts.Isolation, opts.FirstAdmin, restore)
	if err != nil {
		var restoreErr *TenantImportError
		if errors.As(err, &restoreErr) {
			return nil, &TenantImportError{TenantID: manifest.TenantID, Database: restoreErr.Database, Err: err}
		}
		return nil, &TenantImportError{TenantID: manifest.TenantID, Err: err}
	}
	names := append([]string(nil), restored...)
	sort.Strings(names)
	result := &TenantImportResult{
		BundleID:  bundle.BundleID,
		TenantID:  manifest.TenantID,
		Isolation: opts.Isolation,
		Databases: names,
	}
	if created != nil && created.Admin.Username != "" {
		admin := created.Admin
		result.Admin = &admin
		result.SO = created.SO
	}
	return result, nil
}

// openTenantBundle unwraps the bundle DEK, authenticates the manifest
// against the header, checks the exact database set, and verifies and
// decrypts every database. Nothing is written.
func (s *BackupService) openTenantBundle(ctx context.Context, b *TenantBundle, keyRefOverride string) (*tenantBundleManifest, map[string][]byte, error) {
	if b.FormatVersion != tenantBundleFormatVersion {
		return nil, nil, &TenantBundleVersionError{FormatVersion: b.FormatVersion}
	}
	// The signer is checked first: a bundle from outside the trust set
	// never reaches the key-wrap provider.
	if err := s.checkTenantBundleSignature(b); err != nil {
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
	if manifest.FormatVersion != b.FormatVersion || manifest.Algorithm != manifestAlgorithm ||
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
		pt, err := decryptShard(gcm, buildTenantDatabaseAAD(b.BundleID, b.TenantID, entry.Name, b.FormatVersion), entry.Stored)
		if err != nil {
			return nil, nil, &TenantBundleTamperedError{BundleID: b.BundleID, Database: entry.Name}
		}
		plaintexts[entry.Name] = pt
	}
	return &manifest, plaintexts, nil
}

// EncodeTenantBundle frames b as: magic, then length-prefixed fields
// (format version, bundle ID, tenant ID, provider ID, key ref, wrapped
// DEK, sealed manifest, signer public key, signature, database count) and each database's name and
// stored bytes. The framing is canonical: DecodeTenantBundle refuses
// trailing bytes, so every byte of the encoding is either framing it
// checks or a field the manifest authenticates.
func EncodeTenantBundle(b *TenantBundle) ([]byte, error) {
	if err := checkTenantBundleFields(b); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.WriteString(tenantBundleMagic)
	var u32 [4]byte
	binary.BigEndian.PutUint32(u32[:], b.FormatVersion)
	writeLenPrefixed(&buf, u32[:])
	writeLenPrefixed(&buf, []byte(b.BundleID))
	writeLenPrefixed(&buf, []byte(b.TenantID))
	writeLenPrefixed(&buf, []byte(b.ProviderID))
	writeLenPrefixed(&buf, []byte(b.KeyRef))
	writeLenPrefixed(&buf, b.WrappedDEK)
	writeLenPrefixed(&buf, b.SealedManifest)
	writeLenPrefixed(&buf, b.SignerPublicKey)
	writeLenPrefixed(&buf, b.Signature)
	binary.BigEndian.PutUint32(u32[:], uint32(len(b.Databases)))
	writeLenPrefixed(&buf, u32[:])
	for _, db := range b.Databases {
		writeLenPrefixed(&buf, []byte(db.Name))
		writeLenPrefixed(&buf, db.Stored)
	}
	return buf.Bytes(), nil
}

// checkTenantBundleFields refuses a bundle with a field, or a database
// count, a 4-byte length prefix cannot frame.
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

// tenantBundleReader reads EncodeTenantBundle's framing.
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
	n := uint64(binary.BigEndian.Uint32(r.data[:4]))
	if n > uint64(len(r.data)-4) {
		r.err = &TenantBundleMalformedError{Reason: "truncated in " + what}
		return nil
	}
	// n fits the remaining length, so the end is an int without overflow.
	end := 4 + int(n)
	out := r.data[4:end]
	r.data = r.data[end:]
	return out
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
// nothing: ImportTenant does that before trusting any field.
func DecodeTenantBundle(data []byte) (*TenantBundle, error) {
	if !bytes.HasPrefix(data, []byte(tenantBundleMagic)) {
		return nil, &TenantBundleMalformedError{Reason: "not a tenant bundle"}
	}
	r := &tenantBundleReader{data: data[len(tenantBundleMagic):]}
	b := &TenantBundle{}
	b.FormatVersion = r.uint32Field("format version")
	b.BundleID = string(r.field("bundle id"))
	b.TenantID = string(r.field("tenant id"))
	b.ProviderID = string(r.field("provider id"))
	b.KeyRef = string(r.field("key ref"))
	b.WrappedDEK = r.field("wrapped key")
	b.SealedManifest = r.field("manifest")
	b.SignerPublicKey = r.field("signer public key")
	b.Signature = r.field("signature")
	count := r.uint32Field("database count")
	if r.err != nil {
		return nil, r.err
	}
	// Each database takes at least two 4-byte length prefixes.
	if uint64(count) > uint64(len(r.data))/8 {
		return nil, &TenantBundleMalformedError{Reason: "database count exceeds the bundle"}
	}
	seen := make(map[string]struct{}, count)
	b.Databases = make([]tenantBundleEntry, 0, count)
	for i := uint32(0); i < count; i++ {
		name := string(r.field("database name"))
		stored := r.field("database " + name)
		if r.err != nil {
			return nil, r.err
		}
		if _, dup := seen[name]; dup {
			return nil, &TenantBundleMalformedError{Reason: "database " + strconv.Quote(name) + " appears twice"}
		}
		seen[name] = struct{}{}
		b.Databases = append(b.Databases, tenantBundleEntry{Name: name, Stored: stored})
	}
	if len(r.data) != 0 {
		return nil, &TenantBundleMalformedError{Reason: strconv.Itoa(len(r.data)) + " trailing bytes"}
	}
	return b, nil
}

// A tenant bundle is signed by the exporting deployment with a hybrid
// key: ML-DSA-65 (FIPS 204) and Ed25519 over the same message. Import
// accepts a bundle only when its signer's public key is in the importing
// deployment's trust set and BOTH signatures verify, so the bundle stays
// authentic while either scheme holds.
//
// The signed message is the manifest AAD (every header field, the wrapped
// DEK included), the sealed manifest, and the signer's public key. The
// manifest carries each database's digest, so the signature covers every
// byte of the bundle the manifest authenticates.

const (
	// tenantBundleSignatureContext is the ML-DSA context string and the
	// domain label of the signed message.
	tenantBundleSignatureContext = "qrdb-tenant-bundle-signature-v1"

	tenantBundleMLDSASeedSize = mldsa.PrivateKeySize
	// TenantBundleSigningKeySize is the size of an encoded signing key:
	// the ML-DSA-65 seed followed by the Ed25519 seed.
	TenantBundleSigningKeySize = tenantBundleMLDSASeedSize + ed25519.SeedSize
)

// tenantBundleMLDSAPublicKeySize is the size of an ML-DSA-65 public key.
var tenantBundleMLDSAPublicKeySize = len(mustTenantBundleMLDSAPublicKeySize())

func mustTenantBundleMLDSAPublicKeySize() []byte {
	sk, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), make([]byte, tenantBundleMLDSASeedSize))
	if err != nil {
		panic("service: ML-DSA-65 unavailable: " + err.Error())
	}
	return sk.PublicKey().Bytes()
}

// TenantBundleSigner is the exporting deployment's tenant bundle signing
// key. It never leaves the deployment's configuration: bundles carry only
// its public key.
type TenantBundleSigner struct {
	pq  *mldsa.PrivateKey
	ed  ed25519.PrivateKey
	pub []byte
}

// GenerateTenantBundleSigner returns a new signing key from crypto/rand.
func GenerateTenantBundleSigner() (*TenantBundleSigner, error) {
	seed := make([]byte, TenantBundleSigningKeySize)
	if _, err := rand.Read(seed); err != nil {
		return nil, err
	}
	return ParseTenantBundleSigner(seed)
}

// ParseTenantBundleSigner decodes a signing key MarshalSigningKey encoded.
func ParseTenantBundleSigner(encoded []byte) (*TenantBundleSigner, error) {
	if len(encoded) != TenantBundleSigningKeySize {
		return nil, &TenantBundleKeyError{Reason: "a signing key is not " + strconv.Itoa(TenantBundleSigningKeySize) + " bytes"}
	}
	pq, err := mldsa.NewPrivateKey(mldsa.MLDSA65(), encoded[:tenantBundleMLDSASeedSize])
	if err != nil {
		return nil, &TenantBundleKeyError{Reason: "the ML-DSA-65 half of the signing key is refused"}
	}
	ed := ed25519.NewKeyFromSeed(encoded[tenantBundleMLDSASeedSize:])
	edPub, ok := ed.Public().(ed25519.PublicKey)
	if !ok {
		return nil, &TenantBundleKeyError{Reason: "the Ed25519 half of the signing key has no Ed25519 public key"}
	}
	pub := append(pq.PublicKey().Bytes(), edPub...)
	return &TenantBundleSigner{pq: pq, ed: ed, pub: pub}, nil
}

// MarshalSigningKey encodes the signing key for the deployment's key
// file. The bytes are secret.
func (s *TenantBundleSigner) MarshalSigningKey() []byte {
	return append(append([]byte(nil), s.pq.Bytes()...), s.ed.Seed()...)
}

// PublicKey returns the hybrid public key an importing deployment puts in
// its trust set: the ML-DSA-65 public key followed by the Ed25519 one.
func (s *TenantBundleSigner) PublicKey() []byte {
	return append([]byte(nil), s.pub...)
}

// sign returns the hybrid signature over msg: ML-DSA-65, then Ed25519.
func (s *TenantBundleSigner) sign(msg []byte) ([]byte, error) {
	pq, err := s.pq.SignDeterministic(msg, &mldsa.Options{Context: tenantBundleSignatureContext})
	if err != nil {
		return nil, err
	}
	return append(pq, ed25519.Sign(s.ed, msg)...), nil
}

// ParseTenantBundlePublicKey checks that pub is a hybrid public key
// PublicKey returns.
func ParseTenantBundlePublicKey(pub []byte) error {
	if len(pub) != tenantBundleMLDSAPublicKeySize+ed25519.PublicKeySize {
		return &TenantBundleKeyError{Reason: "a trusted public key is not " + strconv.Itoa(tenantBundleMLDSAPublicKeySize+ed25519.PublicKeySize) + " bytes"}
	}
	if _, err := mldsa.NewPublicKey(mldsa.MLDSA65(), pub[:tenantBundleMLDSAPublicKeySize]); err != nil {
		return &TenantBundleKeyError{Reason: "the ML-DSA-65 half of a trusted public key is refused"}
	}
	return nil
}

// verifyTenantBundleSignature reports whether sig is pub's hybrid
// signature over msg. Both halves must verify.
func verifyTenantBundleSignature(pub, msg, sig []byte) bool {
	if ParseTenantBundlePublicKey(pub) != nil {
		return false
	}
	pq, err := mldsa.NewPublicKey(mldsa.MLDSA65(), pub[:tenantBundleMLDSAPublicKeySize])
	if err != nil || len(sig) <= ed25519.SignatureSize {
		return false
	}
	split := len(sig) - ed25519.SignatureSize
	if mldsa.Verify(pq, msg, sig[:split], &mldsa.Options{Context: tenantBundleSignatureContext}) != nil {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(pub[tenantBundleMLDSAPublicKeySize:]), msg, sig[split:])
}

// buildTenantBundleSignedMessage is the message a bundle's signature
// covers.
func buildTenantBundleSignedMessage(b *TenantBundle) []byte {
	var buf bytes.Buffer
	writeLenPrefixed(&buf, []byte(tenantBundleSignatureContext))
	writeLenPrefixed(&buf, buildTenantManifestAAD(b))
	writeLenPrefixed(&buf, b.SealedManifest)
	writeLenPrefixed(&buf, b.SignerPublicKey)
	return buf.Bytes()
}

// WithTenantBundleSigning configures tenant bundle signing: signer signs
// every bundle ExportTenant writes (nil refuses export), and ImportTenant
// accepts only bundles signed by a key in trusted (empty refuses every
// import).
func WithTenantBundleSigning(signer *TenantBundleSigner, trusted [][]byte) BackupServiceOption {
	return func(s *BackupService) {
		s.bundleSigner = signer
		s.bundleTrust = make([][]byte, 0, len(trusted))
		for _, pub := range trusted {
			s.bundleTrust = append(s.bundleTrust, append([]byte(nil), pub...))
		}
	}
}

// LoadTenantBundleSigning reads the signing key and the trusted public
// keys from files inside keyDir, confined via *os.Root like every other
// backup key reference: each name is a bare file name, never a path. An
// empty signingKey leaves export unconfigured; no trust names leaves the
// trust set empty.
func LoadTenantBundleSigning(keyDir, signingKey string, trust []string) (*TenantBundleSigner, [][]byte, error) {
	if signingKey == "" && len(trust) == 0 {
		return nil, nil, nil
	}
	if keyDir == "" {
		return nil, nil, &BackupKeyDirNotConfiguredError{}
	}
	root, err := os.OpenRoot(keyDir)
	if err != nil {
		return nil, nil, &TenantBundleKeyError{Reason: "the key directory cannot be opened", Err: err}
	}
	defer func() { _ = root.Close() }()
	read := func(name string) ([]byte, error) {
		if name == "" || strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
			return nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " is not a bare file name"}
		}
		data, err := root.ReadFile(name)
		if err != nil {
			return nil, &TenantBundleKeyError{Reason: "key file " + strconv.Quote(name) + " cannot be read", Err: err}
		}
		return data, nil
	}
	var signer *TenantBundleSigner
	if signingKey != "" {
		data, err := read(signingKey)
		if err != nil {
			return nil, nil, err
		}
		if signer, err = ParseTenantBundleSigner(data); err != nil {
			return nil, nil, err
		}
	}
	trusted := make([][]byte, 0, len(trust))
	for _, name := range trust {
		pub, err := read(name)
		if err != nil {
			return nil, nil, err
		}
		if err := ParseTenantBundlePublicKey(pub); err != nil {
			return nil, nil, err
		}
		trusted = append(trusted, pub)
	}
	return signer, trusted, nil
}

// checkTenantBundleSignature refuses b unless its signer is trusted and
// its signature verifies.
func (s *BackupService) checkTenantBundleSignature(b *TenantBundle) error {
	if len(b.Signature) == 0 || len(b.SignerPublicKey) == 0 {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleUnsigned}
	}
	trusted := false
	for _, pub := range s.bundleTrust {
		if bytes.Equal(pub, b.SignerPublicKey) {
			trusted = true
			break
		}
	}
	if !trusted {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleUntrustedSigner}
	}
	if !verifyTenantBundleSignature(b.SignerPublicKey, buildTenantBundleSignedMessage(b), b.Signature) {
		return &TenantBundleSignatureError{BundleID: b.BundleID, Reason: TenantBundleBadSignature}
	}
	return nil
}

// Reasons a TenantBundleSignatureError gives.
const (
	TenantBundleUnsigned        = "the bundle is not signed"
	TenantBundleUntrustedSigner = "the bundle's signer is not in the trust set"
	TenantBundleBadSignature    = "the bundle's signature does not verify"
)

// TenantBundleSignatureError refuses an import whose bundle is unsigned,
// signed by a key outside the trust set, or carries a signature that does
// not verify. Nothing is written.
type TenantBundleSignatureError struct {
	BundleID string
	Reason   string
}

func (e *TenantBundleSignatureError) Error() string {
	return "service: tenant bundle " + e.BundleID + " refused: " + e.Reason
}

// TenantExportSigningKeyRequiredError refuses an export on a deployment
// with no tenant bundle signing key configured.
type TenantExportSigningKeyRequiredError struct{}

func (e *TenantExportSigningKeyRequiredError) Error() string {
	return "service: tenant export requires a tenant bundle signing key in the server configuration"
}

// TenantBundleKeyError reports a tenant bundle signing key or trusted
// public key that cannot be loaded. It never carries key bytes.
type TenantBundleKeyError struct {
	Reason string
	Err    error
}

func (e *TenantBundleKeyError) Error() string {
	msg := "service: tenant bundle key: " + e.Reason
	if e.Err != nil {
		var pathErr *os.PathError
		if errors.As(e.Err, &pathErr) {
			return msg + ": " + pathErr.Err.Error()
		}
		return msg + ": " + e.Err.Error()
	}
	return msg
}

func (e *TenantBundleKeyError) Unwrap() error { return e.Err }
