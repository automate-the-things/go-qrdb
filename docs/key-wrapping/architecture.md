# Key Wrapping — Architecture

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

A backup and a tenant's data key are both encrypted with a data-encrypting key
(DEK). The DEK is itself encrypted ("wrapped") under a key-encrypting key
(KEK). `keywrap.Provider` is the one seam that holds the KEK for both, so an
embedder can put it in a TPM, an HSM or a cloud KMS.

The seam has two consumers:

- **Backup** wraps one fresh DEK per encrypted backup
  ([backup-restore](../backup-restore/architecture.md)).
- **The tenant DEK keyring** wraps each version's key
  ([below](#the-tenant-dek-keyring)).

The credential store does not use it. That store has its own seam,
`credentials.KeyWrapper`, set through `node.WithCredentialKeyWrapper`.

## Shape

`keywrap.Provider` has three methods: `ProviderID`, `Wrap` and `Unwrap`. It
takes a DEK and a key reference and returns wrapped bytes, or the reverse. It
never exports the KEK. The key reference is opaque to the package: each
provider decides what it means. It is the same shape
[`cakey.Provider`](../certificate-authority/architecture.md#the-ca-key-provider-seam-pkgcakey)
has for signing.

Providers are found through a `keywrap.Registry`, by provider ID. A registry
holds factories, not providers, so a hardware provider can open its device on
first use. [`seal.StrategyRegistry`](../barrier-seal/architecture.md) works the
same way for sealing.

| Piece | Where | Owner |
|---|---|---|
| `Provider`, `Registry`, `DefaultRegistry`, `SoftwareProvider` | `pkg/keywrap` | go-qrdb |
| Backup envelope: DEK, shard encryption, manifest | `pkg/service` | go-qrdb |
| Tenant DEK keyring | `pkg/dek` | go-qrdb |
| Hardware and cloud-KMS providers | registered at composition | the embedder (go-xkms) |

go-qrdb never imports go-xkms, and ships no hardware or cloud-KMS provider.

## The software provider

`SoftwareProvider` (ID `software`) is the only provider go-qrdb ships. It uses
AES-256-GCM from the Go standard library with a 32-byte key read from a file.
Each `Wrap` uses a fresh random 96-bit nonce, stored in front of the
ciphertext. It adds no authenticated data of its own.

**Every key file lives in one configured directory.** The directory is opened
once, as an `*os.Root`. A key reference is a bare file name inside it, never a
path. An empty name, `.`, `..`, or a name with `/` or `\` is refused before the
filesystem is touched. The reference can come from a remote caller, so a path
would let that caller probe the server's files.

**The file must be a regular file of exactly 32 bytes.** It is never padded,
truncated or hashed to size. The read stops at 33 bytes, whatever the file's
size, and a FIFO does not block it.

**A bad reference gives one error that says nothing about the cause.**
`*KeyAccessError` covers a refused name, a missing file, a non-regular file and
a wrong length. The detail goes to the server log only. `*KeyDirectoryError`
does carry detail; it is raised only when the directory itself cannot be
opened.

**The key is read on every call and zeroed after use.** It is not cached.

**Rotation is a new file with a new name.** Overwriting a key file breaks every
DEK wrapped under the old bytes. Each envelope records the name it was wrapped
under, so old and new files work side by side.

**The directory is server configuration, never a request field.** If `software`
is needed and no directory is set, the call is refused. There is no fallback
location.

## Envelope format

Each encrypted backup gets one fresh random 32-byte DEK. It is never reused and
never stored unwrapped.

```
create:
  provider    := registry lookup(provider_id)
  dek         := 32 random bytes
  wrapped_dek := provider.Wrap(key_ref, dek)
  for each shard:
      stored  := nonce || AES-256-GCM-Seal(dek, plaintext, shard_aad)
      digest  := SHA-256(stored)
  manifest    := { format_version, algorithm, provider_id, key_ref,
                   backup_id, destination, shards: [{shard_id, digest}] }
  sealed_manifest := nonce || AES-256-GCM-Seal(dek, json(manifest), manifest_aad)
  store envelope { FormatVersion, ProviderID, KeyRef, WrappedDEK, SealedManifest }
  wipe(dek)

restore:
  check that metadata and envelope agree on whether the backup is encrypted
  provider    := registry lookup(envelope.ProviderID)
  dek         := provider.Unwrap(key_ref, wrapped_dek)
  manifest    := open sealed_manifest, then check it against the metadata
  pass 1: for each target shard, check the digest and decrypt
  pass 2: import the decrypted shards
  wipe(dek)

shard_aad    = backup_id, destination, shard_id, format_version
manifest_aad = "qrdb-backup-manifest", backup_id, destination, format_version
```

- **The provider is resolved first.** A wrong reference or an unregistered
  provider is refused before any shard is read.
- **The authenticated data ties a shard to its backup.** Restore recomputes it
  instead of reading it from the artifact. A shard moved from another backup,
  or swapped with another shard, does not decrypt.
- **The manifest lists every shard and its digest.** It is sealed under the
  DEK. By default a restore targets the manifest's shard set, so a shard
  deleted from storage is noticed.
- **Pass 1 covers every target before pass 2 starts.** If any shard fails
  verification, nothing is imported and the restore returns
  `*BackupVerificationFailedError`.
- **Pass 2 is per shard.** An import that fails there is reported in
  `RestoreResult.Errors`; the other shards are still imported.
- **Version `1` is the only format.** Its algorithm is `aes-256-gcm`. Any other
  version or algorithm is refused.
- **The backup checksum covers the stored bytes.** For an encrypted backup that
  is the ciphertext, so `qrdb backup verify` needs no key.

### Plaintext backups

A `none` backup has no envelope. It is written only on explicit request.

Metadata and envelope must agree. Metadata that says `none` next to a stored
envelope, or `aes256` without one, is refused with
`*BackupMetadataMismatchError`. This check cannot catch someone who edits the
metadata and also deletes the envelope. So a plaintext restore always needs the
caller's own opt-in (`AllowPlaintext`), and write access to the backup
repository is a privilege to guard.

Creating or restoring a plaintext backup logs a warning. With an audit logger
configured, it also writes an audit record first. If that write fails, the
operation is refused under the default fail-closed policy.

## Backup integration

Encryption is on by default. A create request that names no key reference is
refused unless it asks for `none`. An empty provider ID means `software`.

On restore the provider always comes from the envelope. Only the key reference
can be overridden, for example when the file has another name on this node.

`BackupInfo` exposes `KeyProviderID` only. The wrapped DEK, the key reference
and the format version stay in the envelope.

### No inline key

No request field, flag or environment variable carries backup key bytes. A
caller sends a key reference, and the server resolves it on its own node. A key
in a flag would show up in the process list and in shell history.

## Injection

An embedder registers its provider when it builds the node or server:

```go
registry, err := keywrap.NewDefaultRegistry(keyDir) // has "software"
if err != nil {
	return err
}
err = registry.Register("tpm2", func() (keywrap.Provider, error) {
	return tpm2Provider, nil // the embedder's own keywrap.Provider
})
```

| Server option | Effect |
|---|---|
| `server.WithKeyWrapRegistry(reg)` | Uses this registry for both consumers. |
| `server.WithKeyWrapProvider(p)` | Adds one provider, under its own `ProviderID()`, to the default registry. |
| `server.WithKeyDir(dir)` | Backup's key directory for `software`. |
| `server.WithDEKKeyDir(dir)` | The keyring's key directory for `software`. |

- The two key directories apply only to the default registry. A registry you
  pass in supplies its own `software` provider, or none:
  `keywrap.NewRegistry()` starts empty.
- `server.ResolveCryptoOptions` turns these options into `lifecycle.Infra`,
  which `lifecycle.BuildServices` reads. Hand them to the `sdk/go/node`
  builders, which do this for you. Handing them only to `server.New` is too
  late: the services are already built.
- The standalone `qrdbd` binary ships only `software` and has no way to load
  another provider.

## The tenant DEK keyring

The keyring in `pkg/dek` wraps every version's key through the same registry or
provider that backup gets. With the default registry, each consumer has its own
`software` provider and its own directory.

| | Backup | Keyring |
|---|---|---|
| Daemon flag | `--backup-key-dir` | `--dek-key-dir` |
| Provider | named per backup, default `software` | `server.WithDEKProviderID`, default `software` |
| Key reference | named per backup | the tenant ID, or `server.WithDEKKeyRef` |

Registering a hardware provider makes it available to the keyring but does not
select it. New versions are wrapped under `software` until
`WithDEKProviderID` names another provider. Existing versions keep the provider
and reference they were wrapped under; both are recorded per version and shown
by `qrdb dek status`.

`keywrap.Provider` is not the engine behind the DEK service. That is
`dek.Provider`, set through `server.WithDEKProvider`, for a device that holds
the tenant keys and encrypts by itself. When it is set, the keyring and its
settings are not used. See
[tenant-dek/engineering.md](../tenant-dek/engineering.md#the-engine-seam-dekprovider)
and [release/extension-seams.md](../release/extension-seams.md).

## Trust boundaries

- **The KEK stays in its provider.** Only DEKs and wrapped DEKs cross the
  interface.
- **The operator protects the key files.** File permissions, encryption of the
  disk they are on, and their own backup are outside go-qrdb.
- **Wiping has limits.** go-qrdb zeroes the key buffers it holds. It cannot
  zero the round keys inside the standard library's AES, or copies the runtime
  made. A hardware provider avoids this for the KEK.

## What this does not do

- It derives no keys. Every DEK is random.
- It does not rotate the KEK on a schedule, and does not re-wrap an existing
  backup's DEK under a new KEK.
- It does not wrap one backup's DEK under several KEKs.
