# At-Rest Algorithm Parameters — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-29
> Conflicts with this document are defects. Fix them here first.

SPEC row: `at-rest-algorithm-parameters` ([SPEC.md](../SPEC.md), planned). The
plan is [plans/2723.md](../plans/2723.md).

## State

The header and its registry exist (`pkg/crypto/algparams`). The
constructions take the header one at a time, each in its own change.

Those that have it:

- the unseal key check value, the root token and the discovery frame:
  [Check values and MACs](#check-values-and-macs).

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
| `TestUnsealKeyCheck_CarriesHeaderAndBindsIt` (`pkg/seal`) | the check value's form, and that the header is in the derivation |
| `TestArmShamir_RefusesCheckWithoutHeader` (`pkg/seal`) | the refusals of a check value |
| `TestRootToken_CarriesHeaderInsideMAC` (`pkg/seal`) | the token's form, and that the MAC covers the header |
| `TestMulticast_FrameCarriesHeaderInsideMAC` (`pkg/discovery`) | the frame's form, that the MAC covers the header, and the longest frame |
| `TestMulticast_HeaderlessFrameDropped` (`pkg/discovery`) | a listener drops a frame without a header |
| `TestGateUnsealCheck_RefusesAShamirStatementBeforeActivation` (`pkg/server/lifecycle`) | the feature gate, for Shamir statements alone |
