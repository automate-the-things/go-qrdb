# At-Rest Algorithm Parameters — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2027-01-02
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

## Tests

| Test | Holds |
|---|---|
| `TestHeader_RoundTripsEveryIdentifier` | every registered identifier is stored and read back |
| `TestHeader_GoldenBytes` | the stored layout |
| `TestHeader_CarriesContractNames` | every registered identifier is a name of the agility contract, stored as text; a numeric code is refused |
| `TestParse_RefusesMissingTruncatedAndUnknown` | the refusals above, a cut at every byte included |
| `TestRegistry_RefusesIdentifierTheBuildDisallows` | an algorithm FIPS 140 mode forbids never sees the key |
| `TestAEADIdentifier_MatchesEpochBarrier` (`pkg/seal`) | the name and the cipher are those of the `EpochBarrier` |
| `TestSoftwareWrap_HeaderAuthenticated`, `TestSoftwareUnwrap_RefusesHeaderlessBlob` (`pkg/keywrap`) | a wrapped key carries its header, and is refused without it or with a changed one |
| `TestSoftwareWrap_RefusedBeforeFeatureActive`, `TestAlgorithmHeaderGates_*` (`pkg/server/lifecycle`) | a clustered node waits for the feature, a standalone one does not |
| `TestBackupEnvelope_HeaderReadBeforeManifestOpens`, `TestBackupEnvelope_Version1Refused`, `TestBackupRestore_TamperedHeaderRefused` (`pkg/service`) | a backup's header is judged without a key; version 1, and a missing or changed header, restore nothing |
| `TestAlgorithmHeaderGates_Backup*` (`pkg/server/lifecycle`) | an encrypted backup waits for its feature under every provider; a plaintext backup and a restore do not |
