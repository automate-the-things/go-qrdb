# At-Rest Algorithm Parameters — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-28
> Conflicts with this document are defects. Fix them here first.

SPEC row: `at-rest-algorithm-parameters` ([SPEC.md](../SPEC.md), planned). The
plan is [plans/2723.md](../plans/2723.md).

## State

The header and its registry exist (`pkg/crypto/algparams`). The constructions
take the header one at a time, each in its own change; one that is not in this
list still has the stored format it had:

- `pkg/keywrap` `SoftwareProvider`: the wrapped key, written on a clustered
  node while `key-wrap-algorithm-header` is active
  ([key-wrapping](../key-wrapping/engineering.md)).
- `pkg/service` backup envelope, version 2: `BackupEnvelope.AlgorithmHeader`
  names the AEAD of the shards and the manifest and is in the associated data
  of each. It is read before a key is asked for; version 1 is refused with
  `*BackupEnvelopeVersionError`. A clustered node creates an encrypted backup
  only while `backup-algorithm-header` is active, whichever provider wraps its
  key ([key-wrapping](../key-wrapping/architecture.md#envelope-format)).
- `pkg/dek` `Keyring`: each key version, its wrapped key and every ciphertext,
  written on a clustered node while `dek-algorithm-header` is active
  ([tenant-dek](../tenant-dek/engineering.md#the-algorithm-header)).

The wrapped root key carries it ([below](#wrapped-root-key)), and so does the
credential store ([below](#credential-store)).

Each of these five constructions writes with a `Selection`, whose zero value is
the defaults, and reads with what the header names. Only the package of a
construction can set its selection: no option or configuration field does so
yet, and none may before every member of a cluster is known to read the
identifiers it can name.

Encrypted files and objects (`pkg/seal/encfs`) carry the header:
[Encrypted files and objects](#encrypted-files-and-objects).
The record-name key of an encrypted `file` store carries it too:
[Constructions](#constructions).

Taken since: the volume key (see [Volume key](#volume-key)).

Those that have it:

- the unseal key check value, the root token and the discovery frame:
  [Check values and MACs](#check-values-and-macs).

## Exported surface

`pkg/crypto/algparams`:

```go
package algparams

const (
	AES256GCM        = "AES-256-GCM"
	ChaCha20Poly1305 = "ChaCha20-Poly1305"
	HKDFSHA256       = "HKDF-SHA-256"
	HKDFSHA512       = "HKDF-SHA-512"
	HMACSHA256       = "HMAC-SHA-256"
	HMACSHA512       = "HMAC-SHA-512"
)

type Selection struct { // what a construction writes with; an empty field is the default
	AEAD, KDF, MAC string
}

type Header struct {
	AEAD            string
	KDF             string
	MAC             string
	KDFOutputLength uint32
}

func Parse(record []byte) (Header, []byte, error) // the header and the bytes after it

func (h Header) MarshalBinary() ([]byte, error)
func (h Header) NewAEAD(key []byte) (cipher.AEAD, error)
func (h Header) DeriveKey(secret, salt []byte, info string) ([]byte, error)
func (h Header) NewMAC(key []byte) (hash.Hash, error)

type MissingHeaderError struct{}
type MalformedHeaderError struct{ Reason string }
type UnsupportedAlgorithmError struct {
	Use, Name string
	FIPS      bool
}
```

## Stored form

Integers are big-endian.

| Field | Bytes | Value |
|---|---|---|
| version | 1 | `0x01` |
| AEAD | 1 + n | length, then the identifier; length 0 where the construction has none |
| KDF | 1 + n | the same |
| MAC | 1 + n | the same |
| parameters | 2 + n | length, then the parameters of the KDF; length 0 without a KDF |

The parameters of `HKDF-SHA-256` and `HKDF-SHA-512` are the output length, 4
bytes, from 1 to 8160 and from 1 to 16320. A KDF with costs adds them to its own parameters when it is registered.

An identifier is the name the cryptographic agility contract of go-xkms gives
the algorithm (its section 1), compared exactly. There is no numeric code and
no alias.

A header has one stored form: marshalling a parsed header gives back the bytes
read. A change of this layout takes a new version byte.
`TestHeader_GoldenBytes` holds the bytes.

## Constructions

| Construction | Where the header is | What authenticates it |
|---|---|---|
| Record-name key of an encrypted `file` store (`pkg/storage/file`) | in front of the key, in `.qrdb-file-names` | it is MACed before the record's key, and the file is read through the encrypting file system |

## Rules for a construction

- It writes a header with every record, the default algorithms included, and
  builds its primitive from the header it reads. It never assumes an algorithm
  and never tries a second one.
- `Parse` authenticates nothing. An AEAD construction puts the header's bytes
  in the associated data; a derivation puts them in `info`; a MAC takes them
  before the message. A changed header then gives a failure or a different
  value, never a weaker reading.
- The AEAD of `NewAEAD` draws its own nonce (`NonceSize` is 0) and puts it in
  front of the ciphertext: `nonce (12) || ciphertext || tag (16)`. `Seal` and
  `Open` take a nil nonce.

## Wrapped root key

`pkg/seal/unsealkey.go`: the root key wrapped under the unseal key or the
recovery key of a Shamir barrier. The record is JSON, version 3; `header` holds
the stored form of the header in base64 and takes the place of the algorithm
number of version 2.

- The associated data is
  `go-qrdb/seal/wrapped-root-key/v3|<root key path>|<domain>|<roster digest>|<header>`,
  digest and header in hex.
- The header names an AEAD and nothing else. One that names a KDF or a MAC, or
  that has bytes after it, is a `*MalformedHeaderError`.
- A refusal is `seal.ErrWrappedRootKeyCorrupt` and carries the error of the
  table below. It is given when the record is read, on a sealed node too,
  before a share is asked for.
- Version 2 is refused with `*MissingHeaderError`. Nothing is migrated: a
  Shamir barrier keyed before version 3 is not unsealed by this build.
- The record is read by the node that wrote it, so no feature gate holds it.

## Credential store

`pkg/credentials/keywrap.go`. The header names an AEAD alone, `AES-256-GCM`
unless the service's selection names another; one that names a KDF or a MAC too
is malformed. The selection applies when a data key is created: a stored data
key keeps its algorithm, for the values written under it too. `sealed` is the
output of the header's AEAD.

| Record | Stored form | Associated data |
|---|---|---|
| credential value | `"QCK2" \|\| header \|\| sealed` | `"go-qrdb credential value\x00" \|\| header \|\| store key` |
| data key wrapped by the software strategy | `header \|\| sealed` | `"go-qrdb credential data key\x00" \|\| header` |
| data key record | JSON: `header`, `strategy`, `wrapped` | none: `wrapped` is `header \|\| data key` wrapped by the strategy |

The record's header is the algorithm values are sealed under with that data
key. A `KeyWrapper` takes no associated data, so the header is wrapped in front
of the key, and a record whose header is not the wrapped one is refused with
`*MalformedHeaderError`. A clustered node writes these forms once
`credential-sealed-values` and `credential-algorithm-header` are both active,
and plaintext values until then; a standalone node writes them from the first
write.

A value with the magic `QCK1` and a data key record or wrapped data key without
a header are refused with `*MissingHeaderError`. A missing or malformed header
of a value or a wrapped key also matches `credentials.ErrSealedValueCorrupt`; an
unsupported algorithm does not.

## Encrypted files and objects

`pkg/seal/encfs`, file format version 2. Files and objects share the header.

| Where | What |
|---|---|
| bytes 16 to 63 of the file header | the algorithm header, then zeros |
| the wrapped DEK | DEK (32), flags (1), a copy of the algorithm header |
| associated data of every block, frame and commit slot | the algorithm header, then what the layout binds there |

- A new file names `AES-256-GCM` and no KDF or MAC.
- The key wrap takes no associated data, so the copy sealed with the DEK is
  what makes the header authentic. An open compares the two before it builds
  the AEAD.
- The header's length varies with its identifiers. One longer than 48 bytes is
  refused with `*MalformedHeaderError`, and so is one followed by a byte that
  is not zero. The longest header of the three registered algorithms takes 45.
- Version 1, which named no algorithm, is refused with
  `encfs.ErrUnsupportedVersion`. Nothing rewrites such a file.
- A missing, malformed or differing header also matches
  `encfs.ErrInvalidHeader`. An algorithm the build does not have does not: the
  file is whole.

## Check values and MACs

Each of the three values starts with its header.

| Value | Header names | Form |
|---|---|---|
| unseal key check value (`seal.UnsealKeyCheck`) | `HKDF-SHA-256`, output length 32 | header (22), digest (32): 54 bytes, `seal.UnsealKeyCheckSize` |
| root token (`seal.RootToken.Token`) | `HMAC-SHA-256` | hex of header (18), MAC (32) |
| multicast discovery frame | `HMAC-SHA-256` | header (18), deployment id (8), node id (8), timestamp (8), address length (2), address, MAC (32); integers after the header little-endian |

- **Check value.** The digest is derived from the unseal key with no salt and
  `info` = `qrdb/seal/unseal-key-check/v2`, then the header's bytes. A node
  that takes its first key from its holders' quorum derives the digest with the
  KDF the check value names. `ArmShamir` refuses a check value without a header
  (`*MissingHeaderError`); one whose header names an AEAD or a MAC, no KDF, or
  an output length other than 32 (`*MalformedHeaderError`), since a shorter
  digest would let a wrong key pass more easily; and one with a digest of
  another length (`*seal.InvalidUnsealKeyCheckError`).
- **Root token.** The MAC is keyed with the root key and covers the header, a
  random nonce and the label `go-qrdb/root-token/v2`. No token is stored or
  read back.
- **Discovery frame.** The MAC covers every byte before it. A frame without a
  header, or whose header does not name one MAC and nothing else, is refused
  with `*discovery.AuthenticationError`, and the listener drops it. The header
  leaves room: the longest frame is 329 bytes, and a listener reads 512.
  Discovery precedes membership, so no cluster feature gates the frame: a node
  from before this form and one with it drop each other's frames, and find each
  other only by another discovery method.

The check value is replicated in the owner's signed init statement
([barrier-seal](../barrier-seal/architecture.md)). A member from before this
form refuses it, so a cluster claims a Shamir statement, and prepares one for
signing, only once `unseal-check-algorithm-header` is active on every member.
Until then both are refused with `*feature.NotActiveError`, nothing is recorded
and the node keeps its prepared split. A standalone node gates nothing. No
other statement carries a check value, and none is gated by this feature.

There is no migration. A check value of the form without a header is refused,
so a node that is still to take its first key from such a statement cannot.

## Refusals

| Error | When |
|---|---|
| `*MissingHeaderError` | the record is empty, or its first byte is not the header version |
| `*MalformedHeaderError` | the header is cut short, names no algorithm, or its parameters do not fit its KDF |
| `*UnsupportedAlgorithmError` | the build does not have the algorithm; or, with `FIPS` set, FIPS 140 mode forbids it; or, with an empty `Name`, the header names none for the use asked |

An identifier is checked before a key is touched, on reading, on writing and
when a primitive is built. FIPS 140 mode is what go-quicraft's
`seal.FIPSEnabled` reports, the one predicate of the stack. It refuses
`ChaCha20-Poly1305`; the other registered algorithms are approved.

## Volume key

`volume.DeriveVolumeKey` derives a pool's key with the KDF of the header it is
given. The info string is

```
"qrdb/volume/v2" || 0x00 || header || 0x00 || node id || 0x00 || pool
```

The header names a KDF with an output length of 32 and nothing else. Any other
header is refused with `*volume.VolumeKeyDerivationError`, which wraps the
header's error.

A volume has no place of qrdb's own to keep the header in, so `pkg/seal` keeps
it in the pool's volume key record (`volume_key_record.go`):

| | |
|---|---|
| Key | `<root key path>.volume-key.<hex SHA-256 of the identity>`, in the system barrier's base storage |
| Content | `header \|\| identity`, sealed by the system barrier |
| Identity | `node id \|\| 0x00 \|\| pool` |
| Written | at the pool's first unlock, before the key is derived, only if absent |
| Deleted | with the root key it is sealed under (`DeleteRootKey`, a rolled-back Shamir initialization) |

The record is read at every unlock. One that does not open, has no valid
header or carries another identity is refused: the pool stays locked, the
refusal is logged and audited as a failed `volume_unlock`, and the record is
not replaced. The record is node-local, so it has no feature gate. A
`volume.KeyProvider` a composer supplies derives its keys its own way and has
no record. A system barrier with strategy `none` derives no volume key and
writes no record.

A volume locked under the `v1` derivation does not open: nothing is migrated.

## Tests

| Test | Holds |
|---|---|
| `TestHeader_RoundTripsEveryIdentifier` | every registered identifier is stored and read back |
| `TestHeader_GoldenBytes` | the stored layout |
| `TestParse_RefusesMissingTruncatedAndUnknown` | the refusals above, a cut at every byte included |
| `TestRegistry_RefusesIdentifierTheBuildDisallows` | an algorithm FIPS 140 mode forbids never sees the key |
| `TestAEADIdentifier_MatchesEpochBarrier` (`pkg/seal`) | the name and the cipher are those of the `EpochBarrier` |
| `TestWrappedRootKey_HeaderInAssociatedData` (`pkg/seal`) | a wrapped root key does not open under a header it was not sealed with |
| `TestWrappedRootKey_RefusesHeaderThatDoesNotFit` (`pkg/seal`) | the headers a wrapped root key does not carry |
| `TestWrappedRootKey_Version2Refused` (`pkg/seal`) | the form without a header is refused, on an armed node too |
| `TestWrappedRootKeyGolden_Current`, `TestWrappedRootKeyGolden_Fixtures` (`pkg/seal`) | the bytes of version 3 |
| `TestSoftwareWrap_HeaderAuthenticated`, `TestSoftwareUnwrap_RefusesHeaderlessBlob` (`pkg/keywrap`) | a wrapped key carries its header, and is refused without it or with a changed one |
| `TestSoftwareWrap_RefusedBeforeFeatureActive`, `TestAlgorithmHeaderGates_*` (`pkg/server/lifecycle`) | a clustered node waits for the feature, a standalone one does not |
| `TestBackupEnvelope_HeaderReadBeforeManifestOpens`, `TestBackupEnvelope_Version1Refused`, `TestBackupRestore_TamperedHeaderRefused` (`pkg/service`) | a backup's header is judged without a key; version 1, and a missing or changed header, restore nothing |
| `TestAlgorithmHeaderGates_Backup*` (`pkg/server/lifecycle`) | an encrypted backup waits for its feature under every provider; a plaintext backup and a restore do not |
| `TestDEKKeyring_RecordCarriesHeaderPerVersion`, `TestDEKCiphertext_RefusesFormatsWithoutHeader`, `TestDEKCiphertext_TamperedHeaderFailsOpen` (`pkg/dek`), `TestDEKAlgorithmHeaderGate_ClusteredWaitsForFeature` (`pkg/server/lifecycle`) | the same for the tenant DEK keyring |
| `TestRegistry_FIPSRefusesChaCha20Poly1305`, `TestChaCha20Poly1305_StoredFrame`, `TestSHA512Primitives` | FIPS 140 mode refuses the one identifier it does not approve; each identifier builds the algorithm it names |
| `TestNonDefaultKDF_RoundTripsUnderFIPS140Only` (`pkg/crypto/algparams/fipstest`) | the SHA-512 identifiers with FIPS 140-only enforced |
| `TestSoftwareWrap_NonDefaultRoundTripsAfterReopen` (`pkg/keywrap`), `TestWrappedRootKey_NonDefaultRoundTripsAfterReopen` (`pkg/seal`), `TestBackupEnvelope_NonDefaultRoundTripsAfterReopen` (`pkg/service`), `TestCredentialKeyring_NonDefaultRoundTripsAfterReopen` (`pkg/credentials`), `TestDEKKeyring_NonDefaultRoundTripsAfterReopen` (`pkg/dek`) | what is written with another AEAD is read after a reopen that writes with the default; FIPS 140 mode writes nothing with it |
| `TestHeader_Version1Refused` (`pkg/seal/encfs`) | every open refuses a file or object of version 1, also one relabelled as version 2 |
| `TestHeader_AlgorithmMismatchWithSealedCopyRefused` (`pkg/seal/encfs`) | a header that differs from the copy sealed with the DEK is refused |
| `TestObject_HeaderSelectsAEAD` (`pkg/seal/encfs`) | an object opens under the AEAD its header names, and under no other |
| `TestFile_BindsAlgorithmHeader` (`pkg/seal/encfs`) | blocks, frames and commit slots bind the header |
| `TestAlgorithmHeader_FitsReservedBytes` (`pkg/seal/encfs`) | a header that does not fit the reserved bytes is refused |
| `TestEncfsHeaderGolden_Current`, `TestEncfsHeaderGolden_Fixtures` (`pkg/seal/encfs`) | the bytes of the file header |
| `TestRecordNameKey_HeaderSelectsMAC`, `TestRecordNameKey_HeaderlessKeyFileRefused` (`pkg/storage/file`) | the record-name key's header names the MAC and is part of its input; a key file without one is refused |
| `TestDeriveVolumeKey_HeaderBoundIntoDerivation` (`pkg/volume`) | the info string of the volume key, the header's bytes included |
| `TestDeriveVolumeKey_HeaderThatDoesNotFit` (`pkg/volume`) | a header that does not describe a volume key is refused |
| `TestVolumeKeyRecord_ReadBackAfterReopen` (`pkg/seal`) | the record is written once, sealed, and gives the same key after a restart |
| `TestVolumeKeyRecord_TamperedRecordRefused` (`pkg/seal`) | a changed record keeps its pool locked, and only that pool |
| `TestVolumeKeyRecord_ContentRefused` (`pkg/seal`) | a record of another node or pool, or without a fitting header |
| `TestVolumeKeyRecord_RolledBackInitialization` (`pkg/seal`) | a rolled-back initialization leaves no record behind |
| `TestUnsealKeyCheck_CarriesHeaderAndBindsIt` (`pkg/seal`) | the check value's form, and that the header is in the derivation |
| `TestArmShamir_RefusesCheckWithoutHeader` (`pkg/seal`) | the refusals of a check value |
| `TestRootToken_CarriesHeaderInsideMAC` (`pkg/seal`) | the token's form, and that the MAC covers the header |
| `TestMulticast_FrameCarriesHeaderInsideMAC` (`pkg/discovery`) | the frame's form, that the MAC covers the header, and the longest frame |
| `TestMulticast_HeaderlessFrameDropped` (`pkg/discovery`) | a listener drops a frame without a header |
| `TestGateUnsealCheck_RefusesAShamirStatementBeforeActivation` (`pkg/server/lifecycle`) | the feature gate, for Shamir statements alone |
