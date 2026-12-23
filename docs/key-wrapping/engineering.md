# Key Wrapping — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

## `pkg/keywrap`

```go
const SoftwareProviderID = "software"

type Provider interface {
	ProviderID() string
	Wrap(ctx context.Context, keyRef string, dek []byte) (wrapped []byte, err error)
	Unwrap(ctx context.Context, keyRef string, wrapped []byte) (dek []byte, err error)
}

type ProviderFactory func() (Provider, error)

type Registry interface {
	Register(id string, factory ProviderFactory) error
	Unregister(id string)
	LookupFactory(id string) (ProviderFactory, error)
	ListAvailable() []string
}

type DefaultRegistry struct { /* unexported */ } // implements Registry

func NewRegistry() *DefaultRegistry                              // empty
func NewDefaultRegistry(keyDir string) (*DefaultRegistry, error) // has "software"
func Lookup(r Registry, id string) (Provider, error)             // find and construct
func (r *DefaultRegistry) Lookup(id string) (Provider, error)

type SoftwareProvider struct { /* unexported */ } // implements Provider

func NewSoftwareProvider(keyDir string) (*SoftwareProvider, error)
func (p *SoftwareProvider) Close() error // releases the key directory
```

A `Provider` must be safe for concurrent use.

## `pkg/service` (backup)

These are the key-wrapping parts. The rest of the backup surface is in
[backup-restore/engineering.md](../backup-restore/engineering.md).

| Name | Meaning |
|---|---|
| `BackupOptions.KeyProviderID` | Provider to wrap the DEK with. Empty means `software`. |
| `BackupOptions.KeyRef` | Key reference. Required for `aes256`. |
| `BackupInfo.KeyProviderID` | Provider used. Empty for a `none` backup. |
| `RestoreOptions.DecryptionKeyRef` | Overrides the stored key reference. Empty uses the stored one. |
| `RestoreOptions.AllowPlaintext` | Required to restore a plaintext backup. |
| `BackupEnvelope` | Stored envelope: `FormatVersion`, `ProviderID`, `KeyRef`, `WrappedDEK`, `SealedManifest`. |
| `WithKeyWrapRegistry(r)` | Service option: use this registry. |
| `WithKeyWrapProvider(p)` | Service option: add one provider to the default registry. |
| `WithKeyDir(dir)` | Service option: key directory for `software`. |

`NewBackupService` returns `*keywrap.ProviderAlreadyRegisteredError` when
`WithKeyWrapProvider` names an ID the registry already has.

`pkg/dek` has options of the same names, plus `WithProviderID` and
`WithKeyRef`. See [tenant-dek/engineering.md](../tenant-dek/engineering.md).

## Invariants

- **`Wrap` and `Unwrap` never expose the KEK**, in a return value, an error or
  a log line.
- **Every backup has its own random 32-byte DEK**, never stored unwrapped.
- **Both layers use AES-256-GCM** through `cipher.NewGCMWithRandomNonce`: a
  fresh 96-bit nonce per call, in front of the ciphertext. A third-party
  provider may wrap in its own way.
- **`SoftwareProvider` accepts only a bare file name and exactly 32 bytes.**
  Any other case is `*KeyAccessError`, with the detail in the server log.
- **Shard authenticated data is recomputed on restore**, never read from the
  artifact.
- **Wrong key and tampered bytes look the same.** `Unwrap` returns
  `*UnwrapFailedError` for both.
- **KEK failures and shard failures are different types.** The first is
  `*BackupDecryptionFailedError`, the second `*BackupShardIntegrityError`.
- **Key buffers are zeroed after use** with `secure.Wipe`: the DEK after the
  backup or restore, the KEK after each `Wrap` or `Unwrap`.
- **`Register` refuses a duplicate ID.** Call `Unregister` first to replace a
  provider.
- **An unregistered provider is refused** at create and at restore. It never
  leads to an unencrypted backup.
- **The registered provider list stays on the server.**
  `ProviderNotRegisteredError` has it in `Available`, but its message names
  only the requested ID.

## Errors

`pkg/keywrap`:

| Error | Raised when |
|---|---|
| `KeyAccessError` | The key reference is not a bare name, or does not name a regular 32-byte file. |
| `KeyDirectoryError` | The key directory cannot be opened. |
| `ProviderRegisterError` | `Register` got an empty ID or a nil factory. |
| `ProviderAlreadyRegisteredError` | `Register` got an ID already in use. |
| `ProviderNotRegisteredError` | `LookupFactory` or `Lookup` got an unknown ID. |
| `ProviderClosedError` | `Wrap` or `Unwrap` was called after `Close`. |
| `WrapFailedError` | The cipher could not be built from a valid key. |
| `UnwrapFailedError` | Authentication failed on `Unwrap`: wrong KEK or tampered bytes. |

`pkg/service` (backup):

| Error | Raised when |
|---|---|
| `BackupEncryptionRequiredError` | Encryption was left at its default and no key reference was given. |
| `BackupEncryptionKeyRequiredError` | `aes256` was named and no key reference was given. |
| `BackupKeyDirNotConfiguredError` | `software` is needed and no key directory is set. |
| `BackupDecryptionFailedError` | The provider is not registered or cannot be built, or `Wrap` or `Unwrap` failed. |
| `BackupEnvelopeVersionError` | The envelope has an unknown `FormatVersion`. |
| `BackupManifestInvalidError` | The manifest does not authenticate or decode. |
| `BackupManifestAlgorithmError` | The manifest names an unknown algorithm. |
| `BackupMetadataMismatchError` | Metadata and envelope or manifest disagree. |
| `BackupShardNotFoundError` | A target shard has no stored bytes or no manifest entry. |
| `BackupShardIntegrityError` | A shard's digest or authentication failed. |
| `BackupVerificationFailedError` | A target shard failed before import. Wraps one of the two errors above. |
| `BackupPlaintextRestoreNotAllowedError` | The backup is plaintext and `AllowPlaintext` is not set. |

With `ValidateFirst`, changed shard bytes are caught earlier, as
`*BackupChecksumMismatchError`. `DecryptBackupShard`, used by the offline
restore, returns shard errors without the `BackupVerificationFailedError`
wrapper. Transport codes are in [api.md](api.md#status-and-error-mapping).

## Configuration

Providers are composed in code
([Injection](architecture.md#injection)). The daemon configures only the two
key directories, by flag. Both are empty by default, and neither has a
config-file key or an environment variable.

| `qrdbd start` flag | `lifecycle.Infra` field | Consumer |
|---|---|---|
| `--backup-key-dir` | `KeyDir` | Backup |
| `--dek-key-dir` | `DEKKeyDir` | Tenant DEK keyring |

The backup service opens the `software` provider once, on first use, and keeps
the result, including a failure. Restart the daemon after fixing a key
directory that could not be opened.

## Persistence

The envelope is stored as JSON under its Go field names, separate from the
backup's metadata record, in the same place: the configured `BackupSink`, or
memory without one. `ListBackups` and `GetBackup` return only `KeyProviderID`
from it.

The keyring stores the wrapped key, the provider ID and the key reference in
each version's record.

## Tests

- `pkg/keywrap`: round trip, wrong length, wrong key, tampered bytes, refused
  names, FIFO, key wiping, rotation side by side, and the registry. The
  registry tests use `fakeHardwareProvider`, so the seam is proven with a
  provider that is not `SoftwareProvider`.
- `pkg/service`: the envelope, the refusals above, tampering, dropped shards,
  the plaintext audit gate, and a round trip with `fakeKeyWrapProvider`.
- `cmd/qrdbd/restore_test.go`: an injected registry or provider reaches the
  offline restore.
- `make integration-test-key-wrapping`: runs
  `test/integration/key_wrapping_cli_test.go`, which drives `qrdb backup` over
  each protocol for the round trip and the refusals. Coverage per transport is
  the `key-wrapping` row of `test/integration/COVERAGE.md`.
