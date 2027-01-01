# At-Rest Algorithm Parameters — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2027-01-01
> Conflicts with this document are defects. Fix them here first.

SPEC row: `at-rest-algorithm-parameters` ([SPEC.md](../SPEC.md), planned). The
plan is [plans/2723.md](../plans/2723.md).

## State

The header and its registry exist (`pkg/crypto/algparams`). The constructions
take the header one at a time, each in its own change; those listed under
[Constructions](#constructions) have it, and every other stored format is what
it was.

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

## Constructions

| Construction | Where the header is | What authenticates it |
|---|---|---|
| Record-name key of an encrypted `file` store (`pkg/storage/file`) | in front of the key, in `.qrdb-file-names` | it is MACed before the record's key, and the file is read through the encrypting file system |
| Encrypted files and objects (`pkg/seal/encfs`) | in the reserved bytes of the file header, 16 to 63 | a copy sealed with the DEK, and the associated data of every block, frame and commit slot |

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
  `encfs.ErrUnsupportedVersion`. Nothing rewrites such a file, nor a WAL or
  MANIFEST whose header a crash cut short after the version byte.
- A missing, malformed or differing header also matches
  `encfs.ErrInvalidHeader`. An algorithm the build does not have does not: the
  file is whole.

## Record-name key

`pkg/storage/file`, in an encrypted store. Get, Set, a scan, a snapshot, a
range delete and a batch all return the same error for a key file that is
refused. A batch checks the file before it publishes its journal. A store
without a key file holds no records: a read finds nothing and mints no key.

A store of another format version or at-rest posture is refused at open, and
its records, journal and temporary files stay as they were.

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

## Tests

| Test | Holds |
|---|---|
| `TestHeader_RoundTripsEveryIdentifier` | every registered identifier is stored and read back |
| `TestHeader_GoldenBytes` | the stored layout |
| `TestHeader_CarriesContractNames` | every registered identifier is a name of the agility contract, stored as text; a numeric code is refused |
| `TestParse_RefusesMissingTruncatedAndUnknown` | the refusals above, a cut at every byte included |
| `TestRegistry_RefusesIdentifierTheBuildDisallows` | an algorithm FIPS 140 mode forbids never sees the key |
| `TestAEADIdentifier_MatchesEpochBarrier` (`pkg/seal`) | the name and the cipher are those of the `EpochBarrier` |
| `TestHeader_Version1Refused` (`pkg/seal/encfs`) | every open refuses a file or object of version 1, also one relabelled as version 2 |
| `TestHeader_AlgorithmMismatchWithSealedCopyRefused` (`pkg/seal/encfs`) | a header that differs from the copy sealed with the DEK is refused |
| `TestObject_HeaderSelectsAEAD` (`pkg/seal/encfs`) | an object opens under the AEAD its header names, and under no other |
| `TestFile_BindsAlgorithmHeader` (`pkg/seal/encfs`) | blocks, frames and commit slots bind the header |
| `TestAlgorithmHeader_FitsReservedBytes` (`pkg/seal/encfs`) | a header that does not fit the reserved bytes is refused |
| `TestEncfsHeaderGolden_Current`, `TestEncfsHeaderGolden_Fixtures` (`pkg/seal/encfs`) | the bytes of the file header |
| `TestRecordNameKey_HeaderSelectsMAC`, `TestRecordNameKey_HeaderlessKeyFileRefused` (`pkg/storage/file`) | the record-name key's header names the MAC and is part of its input; a key file without one is refused by every read, scan and write, and no file of the store changes |
| `TestBatch_RefusedNameKeyLeavesNoJournal` (`pkg/storage/file`) | a batch refused for the key file leaves no journal |
| `TestRecordNames_ShortKeyRefusedInFIPSOnlyMode` (`pkg/storage/file`) | a cut key gives `*NameKeyLengthError` under `GODEBUG=fips140=only`, not a panic |
| `TestNew_RefusedStoreIsUnchanged` (`pkg/storage/file`) | a store refused at open keeps every file byte for byte |
| `TestHeader_PendingVersion1Refused` (`pkg/seal/encfs`) | an unfinished WAL or MANIFEST header of another version is refused and not overwritten |
