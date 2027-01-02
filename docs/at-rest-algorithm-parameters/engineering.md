# At-Rest Algorithm Parameters — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-29
> Conflicts with this document are defects. Fix them here first.

SPEC row: `at-rest-algorithm-parameters` ([SPEC.md](../SPEC.md), planned). The
plan is [plans/2723.md](../plans/2723.md).

## State

The header and its registry exist (`pkg/crypto/algparams`). The constructions
take the header one at a time, each in its own change. A construction that is
not listed here keeps its stored format.

The key of an encrypted volume pool is derived with the header:
[Volume key](#volume-key).

## Exported surface

`pkg/crypto/algparams`:

```go
package algparams

const (
	AES256GCM  = "AES-256-GCM"
	HKDFSHA256 = "HKDF-SHA-256"
	HMACSHA256 = "HMAC-SHA-256"
)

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

The parameters of `HKDF-SHA-256` are its output length, 4 bytes, from 1 to
8160. A KDF with costs adds them to its own parameters when it is registered.

An identifier is the name the cryptographic agility contract of go-xkms gives
the algorithm (its section 1), compared exactly. There is no numeric code and
no alias.

A header has one stored form: marshalling a parsed header gives back the bytes
read. A change of this layout takes a new version byte.
`TestHeader_GoldenBytes` holds the bytes.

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

## Refusals

| Error | When |
|---|---|
| `*MissingHeaderError` | the record is empty, or its first byte is not the header version |
| `*MalformedHeaderError` | the header is cut short, names no algorithm, or its parameters do not fit its KDF |
| `*UnsupportedAlgorithmError` | the build does not have the algorithm; or, with `FIPS` set, FIPS 140 mode forbids it; or, with an empty `Name`, the header names none for the use asked |

An identifier is checked before a key is touched, on reading, on writing and
when a primitive is built. FIPS 140 mode is what go-quicraft's
`seal.FIPSEnabled` reports, the one predicate of the stack. The three
registered algorithms are approved.

## Volume key

`volume.DeriveVolumeKey` derives a pool's key with the KDF of the header it is
given. The info string is

```
"qrdb/volume/v2" || 0x00 || header || len(node id) || node id || len(pool) || pool
```

Each length is 8 bytes, big-endian. A node ID and a pool name may hold any
byte, and two different pairs never give the same info string. The header needs
no length before it: it says itself where it ends.

The header names a KDF with an output length of 32 and nothing else. Any other
header is refused with `*volume.VolumeKeyDerivationError`, which wraps the
header's error.

A volume has no place of qrdb's own to keep the header in, so `pkg/seal` keeps
it in the pool's volume key record (`volume_key_record.go`):

| | |
|---|---|
| Key | `<root key path>.volume-key.<hex SHA-256 of the identity>`, in the system barrier's base storage |
| Content | `header \|\| identity`, sealed by the system barrier |
| Identity | `len(node id) \|\| node id \|\| len(pool) \|\| pool`, each length 8 bytes, big-endian |
| Written | at the pool's first unlock, before the key is derived, only if absent |
| Marker | `<root key path>.volume-key-recorded.<the same digest>`, holding the sealed identity; written after the record and before the key is derived |
| Deleted | record and marker, with the root key they are sealed under (`DeleteRootKey`, a rolled-back Shamir initialization); only keys of exactly these two forms, so a root key whose own path starts with `<root key path>.volume-key.` is kept. The root key goes first; what a stopped deletion leaves is cleared when the next root key is created, before it is stored |

The record is read at every unlock. One that does not open, has no valid
header or carries another identity is refused: the pool stays locked, the
refusal is logged and audited as a failed `volume_unlock`, and the record is
not replaced. So is a pool that has the marker and no record: its record is
lost, no new one is written, and the pool stays locked until the record is
restored from a backup. A pool with neither counts as at its first unlock. The
store cannot tell it from a pool of an earlier release, nor from one that lost
both, and then the default header is recorded. Record and marker are
node-local, so they have no feature gate. A `volume.KeyProvider` a composer
supplies derives its keys its own way and has no record. A system barrier with strategy `none` derives no volume key and
writes no record.

A volume locked under the `v1` derivation does not open: nothing is migrated.

## Tests

| Test | Holds |
|---|---|
| `TestHeader_RoundTripsEveryIdentifier` | every registered identifier is stored and read back |
| `TestHeader_GoldenBytes` | the stored layout |
| `TestHeader_CarriesContractNames` | every registered identifier is a name of the agility contract, stored as text; a numeric code is refused |
| `TestParse_RefusesMissingTruncatedAndUnknown` | the refusals above, a cut at every byte included |
| `TestRegistry_RefusesIdentifierTheBuildDisallows` | an algorithm FIPS 140 mode forbids never sees the key |
| `TestAEADIdentifier_MatchesEpochBarrier` (`pkg/seal`) | the name and the cipher are those of the `EpochBarrier` |
| `TestDeriveVolumeKey_HeaderBoundIntoDerivation` (`pkg/volume`) | the info string of the volume key, the header's bytes included |
| `TestDeriveVolumeKey_NamesWithSeparatorsStayApart` (`pkg/volume`), `TestVolumeKeyRecord_NamesWithSeparatorsStayApart` (`pkg/seal`) | two pairs of names that a zero byte joins to the same bytes differ in key, record path and identity |
| `TestDeriveVolumeKey_HeaderThatDoesNotFit` (`pkg/volume`) | a header that does not describe a volume key is refused |
| `TestVolumeKeyRecord_ReadBackAfterReopen` (`pkg/seal`) | the record is written once, sealed, and gives the same key after a restart |
| `TestVolumeKeyRecord_TamperedRecordRefused` (`pkg/seal`) | a changed record keeps its pool locked, and only that pool |
| `TestVolumeKeyRecord_ContentRefused` (`pkg/seal`) | a record of another node or pool, or without a fitting header |
| `TestVolumeKeyRecord_LostRecordKeepsThePoolLocked` (`pkg/seal`) | a pool whose record was deleted after an unlock stays locked and gets no new record; with the record restored it has its key |
| `TestVolumeKeyRecord_NoKeyWithoutTheMarker` (`pkg/seal`) | no key is given before the marker is stored |
| `TestVolumeKeyRecord_RolledBackInitialization` (`pkg/seal`) | a rolled-back initialization leaves no record behind |
| `TestVolumeKeyRecord_RollbackStoppedAtAnyStep` (`pkg/seal`) | a rollback stopped after any step that follows the deletion of the root key, and an initialization stopped while it clears what was left: the next start initializes and unlocks |
| `TestVolumeKeyRecord_LostInitializationRaceKeepsTheRecords` (`pkg/seal`) | an initializer that lost to another one clears none of its records |
| `TestVolumeKeyRecord_DeleteRootKeyOnDisk` (`pkg/seal`) | over a store on disk, `DeleteRootKey` removes its own records and keeps those of a neighbouring root key |
| `TestVolumeKeyRecord_DeleteRootKeyKeepsARootKeyUnderThePrefix` (`pkg/seal`) | a neighbouring root key whose path starts like a record is kept with all it stored |
| `TestVolumeLifecycle_UnlockFailureNamesANewVolumeKeyRecord` (`pkg/seal`) | the log of a failed unlock names a record that was written by the same call |
