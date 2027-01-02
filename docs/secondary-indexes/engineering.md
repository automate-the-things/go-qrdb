# Secondary Indexes and the Query Planner — Engineering Contract

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26
> Conflicts with this document are defects. Fix them here first.

## Exported surface

`sdk/go` (the `kvstore.KVStore` surface the DAO runs over — `AtomicKVStore`,
`FencedCreator`, `MemoryKVStore`, `UsableAsMapKey` — is the key-value
feature's, in [../key-value/engineering.md](../key-value/engineering.md#the-kvstorekvstore-surface--sdkgo)):

```go
func (c *Client) Index() transport.IndexClient
func (c *Client) KVStore() KVStore   // routes index ops to IndexClient

// DAO.SaveIfAbsent's refusal when the store cannot write atomically, whether
// it is not an AtomicKVStore at all or refused the call (the store's refusal
// is then reachable through Unwrap). It matches ErrKVAtomicWriteUnsupported,
// the one marker for the condition across the stack.
type DAOAtomicWriteUnsupportedError = dao.AtomicWriteUnsupportedError

// DAO options, codec constants and sort directions. Prefixed because the SDK
// root has ClientOption namesakes — sdk.WithTimeout is a ClientOption.
var DAOWithShard, DAOWithCodec, DAOWithTimeout, DAOWithPartition, DAOWithDatabase
const DAOCodecJSON, DAOCodecMsgPack, DAOCodecCBOR
const DAOSortAscending, DAOSortDescending
type DAOUnitOfWork, DAOTransactional[E], DAOVersioned, DAOTimestamped
func NewDAOUnitOfWork, RegisterDAOSave[E], RegisterDAODelete[E], WithDAOUnitOfWorkTimeout
type DAOAtomicBatchUnsupportedError

// A secret entity field held in go-enclave protected memory, and the
// refusals that keep it there -- see "Secret entity fields" below.
type DAOSecretBytes
var NewDAOSecretBytes, DAOSecretBytesFromBuffer
type DAOSecretCodecUnsupportedError, DAOSecretEncodingSizeError, DAOSecretFieldIndexedError

// DAOs built from a factory for a named database. The database is resolved
// by DAOFactory.DatabaseKVStore as the partition of its own name, and NEVER
// falls back to the factory's default store: a name the factory cannot
// resolve is refused with DAODatabaseStoreUnresolvedError and nothing is
// built. NewClientDAOFactory resolves a database name to
// Client.DatabaseScoped(name).KVStore(), so against a node the DAO lands in
// that database of the caller's tenant. The database argument selects the
// store only; DAOWithDatabase is the index-name qualifier for databases that
// share one store, a different setting.
func NewDAOTransactional[E](store KVStore, entityType string, newEntity func() E, opts ...DAOOption) (DAOTransactional[E], error)
func NewDatabaseDAO[E](factory *DAOFactory, database, entityType string, newEntity func() E, opts ...DAOOption) (GenericDAO[E], error)
func NewDatabaseDAOTransactional[E](factory *DAOFactory, database, entityType string, newEntity func() E, opts ...DAOOption) (DAOTransactional[E], error)
func NewClientDAOFactory(c *Client) *DAOFactory
type DAODatabaseStoreUnresolvedError

// DAOUnitOfWork.Commit REQUIRES the underlying store to implement
// kvstore.MultiGuardedBatchKVStore: every queued save/delete lands as ONE
// guarded batch proposal (unconditional -- no guards -- but still atomic).
// A store that does not offer the capability is refused with
// *DAOAtomicBatchUnsupportedError -- there is no sequential
// apply-and-compensate fallback, because one is NOT atomic against a
// concurrent reader. A move or rename is therefore safe: a
// delete and a put in the same UnitOfWork commit together or not at all,
// never partially. NewDAOUnitOfWork, RegisterDAOSave and RegisterDAODelete
// are the generic functions a DAOUnitOfWork needs to be constructed and
// populated from outside the module; the type alias alone cannot cross a
// generic function boundary.
//
// FieldHashGenerator and DynamicFieldHashGenerator hash a natural key with
// FNV-1a, which has no resistance to a deliberately engineered collision.
// CryptoFieldHashGenerator and CryptoDynamicFieldHashGenerator hash with
// SHA-256 instead, truncated to 64 bits (the standard construction;
// XOR-folding resists no chosen-collision attack truncation does not).
// Both families land in the same 64-bit ID space and
// share its bounds: roughly 2^32 attempts to find any colliding PAIR when
// the attacker controls both natural-key values (the birthday bound), and
// roughly 2^64 to hit one FIXED victim ID (a generic preimage search).
// SHA-256 does not change either bound; it closes FNV-1a's direct-
// construction attack, which needs no search at all. The FNV-1a generators
// keep FNV-1a, since swapping their hash function in place would orphan
// every entity already persisted under it.
//
// GenericDAO closes the write- and read-side gaps a collision leaves open,
// for every generator that implements DeterministicIDGenerator (all four).
// Save and DAOUnitOfWork's queued saves route a NEW entity's hash-derived
// ID through the store's atomic conditional write. An occupied ID means: a
// record carrying the SAME natural-key value is the SAME logical entity --
// an update, via CompareAndSwap against the record just read so it stays
// atomic -- and only a record carrying a DIFFERENT natural-key value is a
// genuine collision, refused with *DAOIDCollisionError rather than
// silently overwritten. A same-key update whose CompareAndSwap loses every
// retry to sustained concurrent writers refuses with
// *DAOSaveContentionExhaustedError instead -- never *DAOIDCollisionError,
// which is reserved for a confirmed different natural key.
// GetByNaturalKey(ctx, value) derives the lookup ID and calls
// VerifyNaturalKey(entity, entityType, fieldName, value) on the result
// before returning it -- comparing the read-back entity's natural-key
// field against the value the caller looked up by -- so the check is not
// opt-in the way calling VerifyNaturalKey manually after a plain Get is.
// *DAOUnsupportedIDGeneratorError is GetByNaturalKey's refusal when the
// configured generator is not deterministic.
//
// Only the create/save paths verify the natural key, and only
// GetByNaturalKey verifies on read: Get(id), Page, ForEachPage and Delete
// do NOT -- each takes a bare id or an already-loaded entity, never the
// natural-key value a mismatch would be checked against, so there is
// nothing for them to verify.
type DeterministicIDGenerator
type DAOIDCollisionError
type DAOSaveContentionExhaustedError
type DAOUnsupportedIDGeneratorError
var NewCryptoFieldHashGenerator, NewCryptoDynamicFieldHashGenerator
var VerifyNaturalKey
```

`sdk/go/transport`:

```go
type IndexClient interface {
	IndexCreate(ctx context.Context, name, fieldName string, config IndexConfig) error
	IndexDrop(ctx context.Context, name string) error
	IndexQuery(ctx context.Context, indexName, value string) (*IndexQueryResponse, error)
	IndexScan(ctx context.Context, indexName string, start, end *string) (*IndexScanResponse, error) // nil = open bound
	IndexList(ctx context.Context) (*IndexListResponse, error)
}

type IndexConfig struct {
	Unique          bool `json:"unique"`
	Sparse          bool `json:"sparse"`
	Numeric         bool `json:"numeric"`          // order-preserving numeric terms
	CaseInsensitive bool `json:"case_insensitive"`
	KeyPrefix       string `json:"key_prefix"`     // index only keys under this prefix
}

type IndexQueryResponse struct{ Keys []string }
type IndexScanEntry    struct{ Value string; Keys []string }
type IndexScanResponse struct{ Entries []IndexScanEntry }
type IndexListResponse struct{ Names []string }
```

`pkg/index`:

```go
func ParseIndexTags(structType reflect.Type) (map[string]*IndexMetadata, error)

type CompoundIndexDef struct { Fields []string /* ... */ }

type CompoundIndexRegisterer interface {
	CompoundIndexes() []CompoundIndexDef
}
```

### Struct tags

The canonical tag key is `index`; parsing lives in `pkg/index/metadata.go`.

```go
type User struct {
	ID       uint64 `json:"id"`                                   // primary key (EntityID)
	Email    string `json:"email"    index:"unique"`
	Status   string `json:"status"   index:"true"`
	Username string `json:"username" index:"unique,case_insensitive"`
	Name     string `json:"name"`                                  // not indexed
}
```

| Tag value | Meaning |
|---|---|
| `index:"true"` | non-unique index |
| `index:"unique"` | unique index |
| `index:"case_insensitive"` | case-insensitive (strings) |
| `index:"unique,case_insensitive"` | options combine, comma-separated |
| `index:"normal"` | same as `true` |
| `index:"ci"` | same as `case_insensitive` |
| `index:"case_sensitive"`, `index:"cs"` | case-sensitive (the tag default) |
| `index:"sparse"` | recorded on the definition |
| `index:"fulltext"`, `index:"fts"` | a normal index; [full-text search](../full-text-search/) is separate |

An empty tag or an unknown option fails `dao.New`. A tag's case default is
case-sensitive, while the zero value of `index.IndexConfig.CaseSensitive` folds case, so a caller of
`IndexService.CreateIndex` sets it explicitly. A numeric index is never
case-folded.

Tag-declared indexes are registered in the planner catalog at DAO construction.
**No runtime `IndexCreate` call is required for them.**

### Compound indexes

An entity opts in by implementing `CompoundIndexRegisterer`:

```go
func (m Message) CompoundIndexes() []index.CompoundIndexDef {
	return []index.CompoundIndexDef{
		{Fields: []string{"ConversationID", "Timestamp"}},
		{Fields: []string{"ConversationID", "IsRead"}},
	}
}
```

Registered automatically when the DAO is constructed, on a store that builds
compound indexes: only `sdk.NewEmbeddedKVStore` does
([store table](architecture.md#which-stores-maintain-indexes)). **Field order is
significant** — the first field is the leading prefix field.

A definition with `Unique: true` admits one key per value tuple. A KV-engine
transaction carrying `CmdFlagOrderedUnique` (a guarded batch or a unit of work
on `sdk.NewEmbeddedKVStore`) checks its unique compound indexes over all its
writes in op order before it applies (`checkCompoundUniqueBatch`, reading the
index through the batch with `CompoundIndex.GetCompoundInBatch`), and applies
its puts with the same batch-visible check (`PutCompoundBatchOrdered`). Two
writes of one transaction that share a tuple are refused with `ErrConflict` and
write nothing; a tuple moved from one key to another in op order is admitted.
An unflagged transaction keeps the committed-storage check, so an existing log
replays unchanged (`TestEmbeddedKVStore_GuardedBatchUniqueCompoundTuple`).

### Index names

Index names are scoped to a database. A DAO names a tag-declared index by entity type (`genericDAO.indexName`, `pkg/dao/generic_dao.go`); a compound index joins its fields with `_`. A collection names its indexes by collection (`collectionIndexName`, `pkg/service/collection_types.go`):

```
{database}.{entityType}.{field}     # DAO; {entityType}.{field} with no database
{database}.{collection}.{field}     # collection
```

**Examples:**

```
qrdb.User.Email                 # DAO index on User entities in "qrdb"
User.ConversationID_Timestamp   # DAO compound index, no database
qrdb.users.Email                # Email index on the "users" collection in "qrdb"
myapp.users.Email               # Email index in "myapp" (different from qrdb.users.Email)
```

A collection declares indexes in `CreateCollectionRequest.Indexes`
(`service.IndexDefinition{FieldName, Unique, Sparse}`). Its indexes are
case-sensitive, scoped to its documents, and owned by the collection's
incarnation (`index.CollectionOwner`). The collection serves no documents until
every declared index exists; a create whose indexes cannot all be built unwinds
and leaves nothing behind.

## Invariants

- **Index names are `{database}.{entityType}.{FieldName}`.** A bare field name
  is not a valid index name and will not route.
- **An index takes only the keys inside its key scope.** The scope is
  `{tenant}/{database}/` read back off the index name, plus the key prefix the
  creator declared relative to it (`index.IndexConfig.KeyPrefix`, carried on
  the wire by `protocol.IndexCreateOptions.KeyPrefix`). Maintenance, the
  unique-constraint pre-check and the create-time backfill all apply it. An
  index with neither half is unscoped and takes every JSON value in the state
  machine — no transport can create one. See
  [architecture.md](architecture.md#index-key-scope--a-name-is-not-a-predicate).
- **The declared prefix is relative, and the engine composes it.** A caller
  below the namespacing registry declares the prefix it knows
  (`__col:{database}:{collection}#{incarnation}/`, `{entityType}/`) and the registry does not
  touch it; prefixing it there as well would apply the namespace twice.
- **Index updates are atomic with the entity write.** There is no window in
  which the entity is visible and its index entry is not, which is what makes a
  unique constraint enforceable.
- **A unique index rejects the write, it does not overwrite.** Violating
  uniqueness fails the entity write.
- **A transaction or batch is checked in op order.** A value released by an
  earlier delete or overwrite of its holder may be taken by a later op of the
  same set, and not by an earlier one, so the pre-check admits exactly what
  ordered apply admits. An earlier write releases only the entries the key's
  prior value carries (the entries apply removes), so an entry left stale by a
  legacy plain non-JSON overwrite stays held and a set giving its value to
  another key is refused as a conflict. This holds for a command proposed once the cluster
  feature `ordered-unique-check` (`featuregate.OrderedUniqueCheck`) is enabled
  for the group, at once on a standalone or embedded store: such a command
  carries the `protocol.CmdFlagOrderedUnique` trailer byte. A command without
  it, written by an older binary or proposed before the feature was enabled,
  keeps the legacy check, in which only a key deleted in the set frees its
  values (an overwrite does not), so a log replays to the state it committed.
- **A key-scope change rebuilds only a flagged create.** A same-owner
  re-create with a different key scope rebuilds the index at the new scope
  only for a command carrying the rescope flag
  (`protocol.IndexCreateOptions.Rescope`), proposed once the cluster feature
  `index-rescope` (`featuregate.IndexRescope`) is enabled for the group, and at
  once on a standalone or embedded store. A command without it, written by an
  older binary or proposed before the feature was enabled, keeps the existing
  index and its original scope, so every replica and every replay agrees.
- **An entity missing the field has no index entry**, whether or not the index is
  sparse. The sparse flag is recorded with the definition; the engines do not
  read it, and only `kvstore.MemoryKVStore` also leaves out an empty value.
- **Compound prefix rule**: an index `(A, B, C)` serves a query only for a
  contiguous prefix of at least two fields. `A = ?` alone, `B = ?` alone and
  `A = ? AND C = ?` do not use it.
- **Compound key encoding is order-preserving.** Strings: byte-stuffed,
  null-terminated, `\x00` escaped as `\x00\xFF`, terminated `\x00\x00`.
  Numerics: the self-delimiting numeric term (`index.EncodeNumericValue`).
  Changing either encoding invalidates every existing compound index on disk,
  which is why the numeric one is versioned (`index.NumericEncodingVersion`).
- **Numeric terms are exact and versioned.** `index.EncodeNumericValue` parses
  decimal text into a prefix-free term whose byte order is numeric order
  (`-Inf` < negatives < `0` < positives < `+Inf`; `-0` is `0`; `NaN` is never
  indexed and is refused as a bound). `index.IndexConfig.EncodingVersion`
  records the version entries were written under; `IndexConfig.CheckEncoding`
  — called by every index constructor — refuses a numeric definition whose
  version is not current with `*index.StaleEncodingError`. Every create
  handler (`KVEngine`, `MVCCEngine`, the Pebble state machine) sets the
  current version and calls `Index.Clear` before its backfill, so a create is
  also a rebuild. A persisted catalog must store the version per definition
  and rebuild stale ones; it must never open them.
- **Text entries are in value order at `index.TextEncodingVersion`.** A
  single-field text entry stores its value as `index.EncodeTextValue` — the
  string encoding of `index.EncodeCompoundValue` — so `a` and `a:b` are two
  values, an exact lookup returns only the records holding the value, a unique
  index refuses only an equal value, and a range honours an exclusive start and
  an inclusive end. Numeric entries are unchanged. Text encoding 0, the raw
  value followed by `:`, is what every index recorded before the version holds.
  `index.IndexConfig.TextEncoding` records the version and
  `index.TextEncodingOf` reports it. Two command forms
  carry the key order. A create of the earlier form carries only the
  `protocol.IndexCreateOptions.KeyOrder` flag; `KVEngine`, `MVCCEngine` and the
  Pebble state machine apply it exactly as the release before
  `index-key-order-record` does, so it leaves the same catalog record, batch
  grouping and refusals on a member of either release. A create of the
  revised form also carries `protocol.IndexCreateOptions.KeyOrderRecord`, the
  flag `protocol.IndexCreateFlagKeyOrderRecord` (0x04), which a decoder that
  does not know it refuses; the index service sets it only once the cluster
  feature `index-key-order-record` (`featuregate.IndexKeyOrderRecord`) is
  enabled for the group, so a group with a member of the release before
  proposes only the earlier form. A unique text create of the revised form
  over records in its scope that hold a value twice is refused as a conflict
  by `KVEngine`, `MVCCEngine` and the Pebble state machine, before anything is
  cleared or written, only when the command also carries `protocol.IndexCreateOptions.KeyOrderUnique`,
  the flag `protocol.IndexCreateFlagKeyOrderUnique` (0x08), which the decoder
  released with `KeyOrderRecord` refuses, or `UniqueStrict` (below); the
  index service sets `KeyOrderUnique`, beside `KeyOrderRecord`, only once the
  cluster feature `index-key-order-unique` (`featuregate.IndexKeyOrderUnique`)
  is enabled for the group. A revised create with neither flag applies as
  that release applies it: the backfill indexes the first record of a
  duplicated value and skips the second, so members of both releases keep
  equal state. Every engine's backfill skips an entry a unique violation
  refuses, unless the create also carries `protocol.IndexCreateOptions.UniqueStrict`,
  the flag `protocol.IndexCreateFlagUniqueStrict` (0x20), which a decoder
  that does not know it refuses: that create is refused by every engine, and
  its backfill fails rather than skip an entry. A refusal stages nothing, so the existing
  index, its entries and its catalog record stay as they were. The first
  `UniqueStrict` create of the definition of a unique index no such create
  built (its catalog record lacks the flag, so its backfill may have skipped
  an entry) is no no-op on any engine: it checks the records and rebuilds the
  index, its uniqueness taken from the existing definition, so a re-create
  with the API default `Unique=false` checks it too, and the rebuild records
  the flag. The duplicate check runs for exactly the creates the strict
  backfill builds (on MVCC, `revisedStrictBackfill` gates both). A create
  carrying `UniqueStrict` reads the records through the configuration the
  index is opened with (`indexConfigFor`, `pebbleIndexConfig`), so the strict
  backfill never meets a conflict the check let through, and no strict unique
  create over duplicates fails its `Update`; every other create, a rescope
  included, compares values through their value type and case sensitivity
  alone, as the release before the flag does (`engine.UniqueCheckConfig`), so
  members on either release, and a replay of an older log, refuse or accept it
  alike. A failed `Update` on the Pebble store keeps the fail-stop contract:
  the shard stops, and a reopen restores the index set, the catalog marks and
  every other in-memory table from committed storage. Until then the store
  serves each index the failed `Update` rebuilt in its apply batch under the
  definition the name held before the `Update` first changed it, sets again
  the strict marks its writes cleared, and restores the lessor from committed
  storage; it restores nothing else (an index the `Update` dropped and no
  later entry re-bound, a create built outside the batch, the key-order marks
  of such names and the audit chain stay as the failed `Update` left them), so
  a retry on the same open store is not supported. When an index cannot be
  opened again, or the lessor cannot be restored, every later `Update` is
  refused until the store is reopened. An unscoped strict create reads the
  record stored under the zero-length key and the client keys that begin with
  0xFF, and stops just above the longest key its scope can hold
  (`protocol.MaxClientKeyLength`); every record a state machine keeps for
  itself begins below 0xFF. The index
  service sets `UniqueStrict`, with `KeyOrderRecord`, on every text create
  once the cluster feature `index-unique-strict`
  (`featuregate.IndexUniqueStrict`) is enabled for the group, unique or not,
  since only the apply handler knows the definition a re-create keeps; a
  create whose applied definition is not unique drops the flag and applies as
  one without it. Index entries are keyed `idx:` + name +
  `:` + value, so the key range of an index `a` holds every entry of an
  index `a:b`, and neither can tell the other's entries from its own: a
  create of a new index named another index's name extended by `:`, or
  whose name extended by `:` is another index's name, is refused as a
  conflict naming that index, before anything is written, by `KVEngine`,
  `MVCCEngine` and the Pebble store, when the command carries
  `protocol.IndexCreateOptions.NameRanges`, the flag
  `protocol.IndexCreateFlagNameRanges` (0x10), which a decoder that does not
  know it refuses; the index service sets it on every create only once the
  cluster feature `index-name-ranges` (`featuregate.IndexNameRanges`) is
  enabled for the group. Indexes that already share a range keep it, and a
  re-create of one that changes nothing stays a no-op. A re-create that would
  rebuild one — at the ordered encoding, another value type or another key
  scope, or as the first `UniqueStrict` create of a unique index — first
  clears its range, and would delete the other index's entries
  with it. It is refused as a conflict naming that index, before anything is
  cleared (`index.NameRangeReplaceMessage`), when the command carries
  `protocol.IndexCreateOptions.NameRangesRebuild`, the flag
  `protocol.IndexCreateFlagNameRangesRebuild` (0x40), which a decoder that
  does not know it refuses. It is a flag of its own because the releases that
  have `NameRanges` rebuild under it: the index service sets it on every
  create only once the cluster feature `index-name-ranges-rebuild`
  (`featuregate.IndexNameRangesRebuild`) is enabled for the group. On
  `KVEngine` it also refuses a rebuild that would clear the entries of a
  compound index sharing the range, one of the same name included; the other
  two engines hold no compound index. The refusal names the least-named
  single-field index sharing the range or, with none, the least-named compound
  index. A create without a flag applies as the release before that flag
  applies it, so members of both releases keep equal state. A drop has no such
  refusal, and its effect differs per engine: `MVCCEngine` and the Pebble store
  clear the range of the dropped index, sharers' entries included, while
  `KVEngine` removes only the catalog record (`dropIndexEntries`) and keeps
  the physical entries until a later create or registration of an index clears
  the range they lie in.
  Both forms share these rules. A create over
  a text index stored at an older encoding (`indexdef.TextEncodingUpgrade`)
  clears and rebuilds it from its records, and a repeated create at the same
  encoding, or a text re-create of the same owner over an ordered index, stays
  a no-op. That rebuild keeps the
  existing definition — field, uniqueness, case folding and key prefix
  (`indexdef.RebuildOptions`) — as the same-owner contract below
  keeps it for every other re-create, so a re-create with the API default
  `Unique=false` never drops a unique constraint. The comparison is one-way: a
  create never moves an index off the ordered encoding it records, since a
  command proposed before activation, or on a member yet to observe it, can
  commit after a re-create; a value-type or rescope rebuild keeps an ordered
  index ordered (`indexdef.KeepTextEncoding`). The index
  service sets `KeyOrder` once the cluster feature `index-key-order`
  (`featuregate.IndexKeyOrder`) is enabled for the group and the create also
  records its definition in the index catalog (`Catalog`), and at once on a
  standalone or embedded store; `MVCCEngine` ignores `KeyOrder` on a create
  without `Catalog`, so the definition and the rebuilt entries commit
  together in the apply batch. Until both `index-catalog` and
  `index-key-order` are enabled, the service proposes no create of a new name,
  text or numeric: it refuses it with the retryable `*feature.NotActiveError`,
  since a create without a catalog record builds an index a restarted or
  recovered member does not have. A create naming an index the shard already
  holds at that value type is answered as at any other time.
  `kvStoreAdapter.RegisterEntityIndexes` waits up to 30 seconds for the
  features and then returns the refusal, which is not a permanent one. The MVCC catalog record is the definition the
  create applied, so a restored index keeps the encoding it was written at and
  is never read in the new one before a create rebuilds it. The Pebble state
  machine records a key-order create's definition in the same catalog keys,
  in the apply batch, and backfills it through the indexed apply batch, so a
  put earlier in the same `Update` is indexed as it is in a separate one; a
  create without key order removes the record. Only the revised form adds
  behaviour: its first create over an ordered index the earlier form built
  rebuilds it so its definition is recorded, and the Pebble state machine
  stages the clear and backfill of an ordered create in the apply batch, keeps
  a later create of that index in the same `Update` in that batch, and on a
  failed commit puts back the definition and instance the index had before.
  The Pebble state machine removes the record on drop and restores the
  recorded indexes on `Open` and `RecoverFromSnapshot`, replacing an instance
  built at another encoding and withdrawing an instance with no record that
  had one or is ordered, whichever form built it. The
  `KVEngine` entity-registration path (`RegisterEntityType`, which
  `sdk.NewEmbeddedKVStore` uses) builds its local indexes at
  `index.TextEncodingVersion`; `index.IndexManager.RegisterIndexes` stays at
  text encoding 0.
- **A numeric definition reaches the engine from every entry point.**
  `kvstore.EntityIndex.Numeric` is the DAO's request; the system-tenant
  adapter (`lifecycle.kvStoreAdapter`) turns it into
  `IndexConfig.ValueType = IndexValueTypeNumeric`, the SDK adapter into
  `transport.IndexConfig.Numeric`, and every transport — REST, gRPC, Unix,
  QUIC, MCP, embedded — carries that flag (and `CaseInsensitive`) to
  `protocol.IndexCreateOptions`. `MemoryKVStore` builds the same terms, and a
  re-registration with a different value type is an `IndexRegistrationError`
  there, as any divergent definition is.
- **The DAO asks for numeric terms only where the JSON is a number.**
  `pkg/dao.hasNumericTerms` is true for an integer or float kind whose type
  implements neither `json.Marshaler` nor `encoding.TextMarshaler`. Only such
  single-field indexes are advertised to the planner with their `FieldType`;
  a compound index with a numeric member is not advertised, because
  `EntityIndex` has no per-member value type.
- **No time value is looked up in a single-field index.** `pkg/dao.isTimeType` marks
  `time.Time` and `*time.Time` fields, whose index holds JSON text that is not
  in time order. `buildCatalog` does not advertise them, and `answersByScan`
  sends an index verb given a time value to `scanKeys`, which filters the
  records with the planner's evaluator. A store that refused the indexes still
  answers the verb with `kvstore.ErrIndexUnsupported`.
  `TestDAO_IndexedTimeAnswersAsFullScan` asks every operator of an
  indexed time field and of an unindexed one holding the same value. The
  compound verbs (`QueryByCompoundIndex`, `ScanByCompoundIndex`) do not scan:
  they pass a time to the store as text.
- **A consumed range predicate is answered exactly by the scan.** The planner
  does not post-filter the predicate a scan plan consumes, so
  `planner.Plan.RangeStartExclusive` (`>`) and `RangeEndExclusive` (`<`) are
  binding. `pkg/dao.scanInterval` turns a plan into the half-open
  `[start, end)` `kvstore.KVStore.ScanIndex` answers; "the value after v" is
  `v` followed by one `0x00` byte (`successorBound`), which on a numeric index
  `index.ResolveNumericScanBound` reads as the next term after the number.
  `TestDAO_NumericRangeMatchesBruteForce` checks every operator against a
  brute-force filter over random integers and floats.
- **PREFIX is a post-filter even when it picks the index.** A prefix scan has
  a lower bound only, so `Plan.PostFilters` keeps the `OpPrefix` predicate
  (`prefixIsResidual`) and trims what the scan read past the prefix. On a
  numeric field PREFIX is never planned on the index at all
  (`isNumericFieldType`): it asks about the decimal spelling.
- **An invalid numeric bound is the caller's error.**
  `index.InvalidNumericBoundError` classifies as `InvalidArgument` (400 /
  `INVALID_ARGUMENT`) through the `ReadError` that carries it, never as a
  server fault.
- **`index.IndexValueTypeFixed64` is not a numeric index.** It is the compound
  member type for values the caller already encoded as eight ordered bytes —
  SQL primary-key columns (`catalog.KeyCodec`) — and splits back at a fixed
  width. Their stored key format is independent of the numeric index term.
- **Every index adds one storage write per entity `Put`/`Delete`.** Read speed
  is bought with write amplification, and that is the whole trade.
- **Where index entries live.** A relational table's
  index entries live under the reserved `__idx:` namespace, which user KV
  enumeration does not return — see
  [../key-value/engineering.md](../key-value/engineering.md). The entries of a
  named secondary index are keyed `idx:` + name + `:` + value, as described
  above.
- **A store that cannot index says so; it never answers empty.**
  `kvstore.KVStore` implementations return `kvstore.ErrIndexUnsupported` from
  `RegisterEntityIndexes` and from every index query method when they maintain
  no indexes. `(nil, nil)` is forbidden — it is indistinguishable from a
  maintained index with no matches.
- **The planner's catalog reflects the STORE, not just the entity.** `pkg/dao`
  probes the capability at construction; a refusing store yields an empty
  catalog, so tagged fields are answered by full scan rather than by an index
  nobody maintains. Without this, adding an `index:` tag is what breaks a
  query.
- **Only `ErrIndexUnsupported` degrades.** Any other registration error fails
  DAO construction. Treating a transient index-subsystem failure as a
  capability statement would permanently downgrade the DAO to full scans.
- **Every index records its OWNER, and creation is idempotent only for it.**
  `index.IndexConfig.Owner` names the object whose lifecycle created the index
  — `index.CollectionOwner(database, collection, incarnation)` for a
  collection's, the empty string for the explicit API and for an index with
  no recorded owner. It travels as a trailing extension of the
  index-create command, and every state machine that applies index commands
  keeps it beside the index. Re-creating a name under the SAME owner succeeds
  without reconciling the definition — the existing definition wins — with two
  exceptions. A re-create asking for a different value type rebuilds the index
  at that type (`engine.IndexCreateValueType`; see
  [architecture.md](architecture.md#numeric-order)), so a field declared
  numeric after it was indexed as text gets numeric terms. A re-create carrying
  the rescope flag rebuilds it at the new key scope, as above. Creating
  a name another owner holds is **refused** (`index.OwnershipError`, reported
  as an application error so the apply advances; 409 / `FAILED_PRECONDITION` on
  the wire) instead of silently adopting an index somebody else made. Any other
  divergent same-owner re-create must still be refused, or the previous index
  dropped, *before* the proposal. This is why an index left behind by a teardown is a
  correctness problem and not a space leak: the survivor silently overrides
  the definition the next creator asked for, and a `unique` constraint that
  creator requested is never enforced.
- **Index drop is idempotent.** Dropping a name that is not registered
  succeeds, so a teardown that is retried after an interruption costs nothing
  where it has already run.
- **Every transport's drop is owner-checked.** `IndexServicer.DropOwnedIndex`
  removes an index only when the recorded owner matches, decided on the apply
  path in the same step as the removal, and otherwise leaves it and returns
  `index.OwnershipError`. The explicit index API drops with the explicit owner
  (`index.ExplicitOwner`), so it removes an index with no recorded owner and
  refuses one a collection owns — 409 / `FAILED_PRECONDITION` — rather than
  remove a collection's `unique` constraint out from under it.
  `IndexServicer.DropIndex` removes an index whoever owns it; it is the drop
  whole-scope teardowns (`DROP DATABASE`, deleting a tenant) issue, since a
  scope owns everything in it, and no transport reaches it. The owner-checked drop is a trailing extension of the
  index-drop command; a drop command without it is unconditional. An
  embedder-supplied
  `statemachine.IndexManager` receives the owner on `CreateIndex` (in its
  options) and the drop options on `DropIndex`, and must enforce both.
- **An index created as part of another object's lifecycle is dropped by that
  object's teardown.** A collection's indexes are named
  `{database}.{collection}.{field}` and are dropped by `DropCollection`, after
  its documents and before its metadata (see
  [../collections/architecture.md](../collections/architecture.md)); a
  relational table's index data is reclaimed by `DROP TABLE` before its catalog
  entry. `DROP INDEX` on a relational table hands the index's entries to the
  reclaim sweeper instead of deleting them inline, and `RENAME INDEX` moves no
  entries at all (see `docs/sql/engineering.md`, "Index entries are keyed by
  incarnation, not name").
- **Lifecycle ownership is persisted, not derived from the name.** An index
  created through the explicit API under a name a collection would derive
  refuses the collection's create rather than being adopted, and survives the
  collection's drop; a collection's own indexes are removed by its drop and by
  nothing that does not own them, except a whole-scope teardown or an explicit
  unconditional drop. The owner names a collection's *incarnation*, so a
  collection dropped and created again under the same name cannot adopt or
  remove its predecessor's leftovers either. See
  [../collections/architecture.md](../collections/architecture.md#index-ownership).

## Index lifecycle

The methods below are `service.IndexServicer`'s (`index.IndexServicer`).

### Creation

```go
err := indexService.CreateIndex(ctx, "qrdb.User.Email", "Email", service.IndexConfig{
    Unique:        true,
    CaseSensitive: true,
})
if err != nil {
    // e.g. *index.OwnershipError when another owner holds the name
}
```

### Lookup

```go
// Exact match: the keys of every entity whose Email is the value
keys, err := indexService.Query(ctx, "qrdb.User.Email", []byte("alice@example.com"))
```

### Range Scan

```go
// Half-open range [start, end): index value → matching keys
entries, err := indexService.Scan(ctx, "qrdb.User.Status", []byte("active"), []byte("inactive"))
// Returns every value v with "active" <= v < "inactive"
```

### Listing

```go
// The names of every registered index
names, err := indexService.ListIndexes(ctx)
```

### Deletion

```go
// Drop an index created through the index API
err := indexService.DropOwnedIndex(ctx, "qrdb.User.Email", index.ExplicitOwner)
// Query and Scan on the name now return not-found
```

`DropOwnedIndex` refuses an index a collection owns (`*index.OwnershipError`);
an absent index is success. `DropIndex` drops whoever owns the index and is
reserved for whole-scope teardown (DROP DATABASE, tenant deletion); no
transport reaches it.

There is no rebuild call: drop the index and create it again, and the create
backfills it from the entities already stored.

## Query planner

The DAO's `QueryBuilder` turns its filters into `planner.Predicate` values, builds an index catalog from the entity, calls `planner.New(catalog).Plan(predicates)`, and executes the plan against the DAO's `kvstore.KVStore`.

The `pkg/planner/` package contains:

- **Planner** -- Cost-based query optimizer
- **Predicate** -- Query filter representation (field, operator, value)
- **Plan** -- The chosen strategy (`PlanType`: `PlanFullScan`, `PlanIndexLookup`, `PlanIndexScan`, `PlanCompoundIndexLookup`, `PlanCompoundIndexScan`, `PlanIndexIntersection`) plus the post-filters
- **Cost estimates** (`pkg/planner/cost.go`) -- Hardcoded constants per strategy

An index intersection reads the record keys each index selects and loads the
records whose key every index returned. Records are matched by key, never by
their contents.

The planner works on `planner.Predicate` (`pkg/planner/types.go`):

```go
type Predicate struct {
    Field    string
    Op       Op
    Value    interface{}
    ValueEnd interface{}   // upper bound; used with OpBetween
    Values   []interface{} // membership set; used with OpIn
}
```

### Fluent query API

```go
// Terminal methods execute the query; builder methods chain.
func (d *genericDAO[E]) Find(ctx context.Context) *QueryBuilder[E]

func (q *QueryBuilder[E]) Where(expr string, args ...interface{}) *QueryBuilder[E]
func (q *QueryBuilder[E]) OrderBy(field string, dir ...SortDirection) *QueryBuilder[E]
func (q *QueryBuilder[E]) Limit(n int) *QueryBuilder[E]
func (q *QueryBuilder[E]) Page(page, pageSize int) *QueryBuilder[E]

// Terminals: context is captured at Find(ctx), not re-passed here.
func (q *QueryBuilder[E]) Execute() ([]E, error)
func (q *QueryBuilder[E]) ExecutePage() (PageResult[E], error)
func (q *QueryBuilder[E]) First() (E, error)
func (q *QueryBuilder[E]) Count() (int, error)
```

`SortDirection` is an int alias with constants `dao.SortAscending`
(default) and `dao.SortDescending`. Direction is **not** a string.

`ExecutePage` defaults to page 1 with 25 entities; `First` returns a
`NotFoundError` when nothing matches.

### Operators and validation

`Where` parses each expression before anything executes (`parseExpression`,
`pkg/dao/filter.go`). The builder records the first error and the terminal
method returns it without running the query. Exactly these nine operators are
accepted; any other is `*dao.UnsupportedOperatorError`.

| Operator | Syntax | Example | Index Strategy |
|----------|--------|---------|-----------------|
| Equality | `=` | `Age = 30` | IndexLookup (cost 1 unique, 10 normal) |
| Inequality | `!=` | `Status != "inactive"` | FullScan + post-filter |
| Greater than | `>` | `Price > 100` | IndexScan (cost 50) |
| Greater or equal | `>=` | `CreatedAt >= 1704067200` | IndexScan (cost 50) |
| Less than | `<` | `Stock < 10` | IndexScan (cost 50) |
| Less or equal | `<=` | `Score <= 100` | IndexScan (cost 50) |
| IN (multi-value) | `IN` | `Role IN ?` with a slice argument | IndexLookup (cost 10) |
| BETWEEN (range) | `BETWEEN` | `Age BETWEEN ? AND ?` | IndexScan (cost 50) |
| Prefix matching | `PREFIX` | `Name PREFIX ?` | IndexScan (cost 50) with `PREFIX` kept as a post-filter; never on a numeric field |

`BETWEEN` takes two arguments; every other operator takes one. `IN` takes one
slice of any element type; a `[]byte` is one value, not a slice. Values come only from the `?` arguments: the parser reads the field and
the operator and ignores the rest of the expression, so a value concatenated
into the string is never read, and with no argument the query fails with
`*dao.ExpressionParseError`.

A field name that is neither an exported struct field nor its `json` tag name
is `*dao.FieldNotFoundError`. `Where` resolves a `json` name to the Go field
name; when a `json` name equals another field's Go name, the Go name wins.
`OrderBy`, `GroupBy` and the aggregation functions take the Go name only.

Every operator but `PREFIX` compares numbers by value, whatever their Go types,
and exactly: two different integers above 2^53 are never equal. `=`, `!=` and
`IN` treat a number and a non-number as different.

They compare times as instants and strings as text. Two `time.Time` values are
equal when they are the same instant, whatever their offsets, and a type defined
as `type Status string` compares like a plain `string`. `>`, `>=`, `<`, `<=` and
`BETWEEN` match nothing when the two values have no order: values of different
kinds (text against a time field), a type without an order such as a `bool`, or
a `NaN`.

A predicate on a `time.Time` or `*time.Time` field is never planned on an index,
even when the field is tagged with one: the index holds the time's JSON text,
which is not in time order. The query uses an index on another field, or a full
scan, and filters on the time.

### Execution

`!=` never uses an index. `OrderBy` sorts the full result in memory after
filtering: numbers by value, `time.Time` in time order, every other type by its
text form. Entities with equal values keep their order. `Limit` applies after sorting. The planner does not consider ordering. If an
index plan's store reports `kvstore.ErrIndexUnsupported`, the query falls back
to a full scan with every predicate as a post-filter.

### Explicit index methods

These bypass the planner. The single-field methods take the indexed field's
name; the compound methods take the compound index name,
`<Entity>.<Field1>_<Field2>`, prefixed with `<database>.` on a database-scoped
DAO. They never fall back to a full scan: a store that cannot serve the index
returns `kvstore.ErrIndexUnsupported`. Compound indexes hold numeric members as
text, so a compound range over one compares text.

```go
// Exact-value lookup on an indexed field:
results, err := userDAO.QueryByIndex(ctx, "Email", "alice@example.com")

// Half-open range scan on an indexed field:
results, err := userDAO.ScanByIndex(ctx, "Age", 18, 65)

// Paginated lookup on an indexed field:
page, err := userDAO.PageByIndex(ctx, "Status", "active",
    dao.PageQuery{Page: 1, PageSize: 25})

// Compound index lookup:
results, err := userDAO.QueryByCompoundIndex(ctx, "User.TenantID_Status",
    []interface{}{"acme", "active"})
results, err = userDAO.ScanByCompoundIndex(ctx, "User.TenantID_Status",
    []interface{}{"acme"}, "active", "pending")
```

## Query security

The fluent query API takes caller text and is hardened accordingly:

- **Field validation** — the field must resolve on the entity type; unknown
  fields are rejected.
- **Operator whitelist** — only whitelisted operators parse.
- **Parameterized values** — values bind as parameters and are never
  concatenated into expression text.
- **Zero-allocation expression parser** — no intermediate strings are built from
  caller input.

A change that relaxes any of these is a security change and needs a security
review.

## DAO aggregations

The fluent query API can aggregate as well as filter. Aggregation runs on top of
whatever plan the planner chose, so it inherits index selection.

```go
result, err := orderDAO.Find(ctx).
	GroupBy("CustomerID").
	Aggregate(dao.Count(), dao.Sum("Amount"), dao.Avg("Amount"),
		dao.Min("Amount"), dao.Max("Amount"))
```

| Constructor | Result alias | Result type |
|---|---|---|
| `dao.Count()` | `count` | `int64` |
| `dao.Sum(field)` | `sum_{field}` | `float64` |
| `dao.Avg(field)` | `avg_{field}` | `float64` |
| `dao.Min(field)` | `min_{field}` | `float64` |
| `dao.Max(field)` | `max_{field}` | `float64` |

```go
type AggregateResult struct{ Groups []GroupResult }
type GroupResult struct {
	Key    interface{}            // group key value; nil when no GroupBy
	Values map[string]interface{} // alias -> computed value
}
```

**Without `GroupBy`, every matching entity is one group**, so the result is
`Groups[0]`. When nothing matches, `Groups` is empty.

Each function is computed on its own: any mix of functions and fields in one
call returns, for each, the value it returns when asked alone.

Every entity the `Where` filters match is loaded first, then fed to one
in-memory accumulator set per group, so memory grows with the matching entities.
`OrderBy` and `Limit` do not apply.

Aggregation limitations:

- Values are `float64` except `Count`, which is `int64`. **Integer precision is
  lost above 2^53.**
- **`GroupBy` supports a single field only.** Multi-field grouping does not
  exist.
- Results are unsorted; sort in application code.
- All matching entities are loaded before grouping, so a wide query is bounded
  only by its `Where` filters.
- `GroupBy` and the aggregated fields are named by Go field name.

Time-series aggregation is a different mechanism with its own functions and
bucketing; see [time-series/engineering.md](../time-series/engineering.md).

## Secret entity fields

`dao.SecretBytes` (`sdk.DAOSecretBytes`) is an entity field for secret key
material. Its bytes live in a `secure.Buffer` (go-enclave protected memory:
mlocked, guard-paged, outside the Go heap) and the entity codec moves them
between that buffer and the record without leaving a plaintext copy on the
heap that nothing can wipe.

```go
type Credential struct {
	ID    uint64           `msgpack:"id"`
	Label string           `msgpack:"label" index:"true"`
	Key   dao.SecretBytes  `msgpack:"key"`
}

key, err := dao.NewSecretBytes(raw)   // raw is wiped, success or failure
credDAO, err := dao.New[*Credential](store, "creds", newCredential,
	dao.WithCodec(dao.CodecMsgPack))
```

- **Construction.** `NewSecretBytes(src)` moves `src` into protected memory and
  wipes `src` on every path; an empty `src` is `*secure.InvalidSizeError`.
  `SecretBytesFromBuffer(buf)` takes ownership of a buffer that never touched
  the heap. Access is `WithBytes(fn)` (a borrow for the call), `Len`,
  `IsZero`, `Buffer`; `Destroy` / `DestroyErr` wipe and release.
- **A handle, not a value.** Copies of a `SecretBytes` share one buffer, and
  `Destroy` through any copy wipes it for all. Every `Get`, `Find` or page
  decodes a new buffer the caller owns and must `Destroy`; decoding into an
  entity replaces the handle it held without destroying it. The zero value
  holds nothing and encodes as nil.
- **The codec is chosen by the entity type.** `dao.NewCodec` (and so
  `dao.New`) inspects the entity type statically; a type holding a
  `SecretBytes` — directly, or inside a struct, pointer, slice, array or map —
  gets the secret-carrying encoding for the requested codec, or is refused
  when the codec has none. A `SecretBytes` stored in an interface-typed field
  is invisible to that inspection; declare the field with its static type.

| Codec | Secret fields | Why |
|---|---|---|
| MessagePack (`CodecMsgPack`) | **supported**, as one raw bin item | encoding measures the record, then writes the secret straight from its protected pages into a record allocated at exactly that size; decoding reads the bin item straight from the record into a new protected buffer |
| JSON (the DAO default) | refused | base64 of the plaintext is built in the encoder's pooled buffer |
| YAML, TOML | refused | encode through `encoding.TextMarshaler` and growing buffers |
| BSON, CBOR | refused | encode through pooled writer buffers the DAO cannot wipe |
| ProtoBuf | refused | encodes generated `proto.Message` types, which cannot declare the field |

The refusal is `dao.CodecCreationError` wrapping
`dao.SecretCodecUnsupportedError{CodecType}`, returned when the codec is built
— an entity type with a secret field cannot reach a store through a codec that
would copy it. MessagePack secret support is in every build.
`SecretBytes` also refuses `encoding/json` and `encoding.TextMarshaler`
directly, so an entity marshalled outside the DAO (into a log line) fails
rather than leaks, and every `fmt` verb prints `dao.SecretBytes(redacted)`.

**The one heap copy is the record.** On a save the encoded record is the only
heap copy of the plaintext the codec makes, and it is handed to the store; on
a read the record the store returns is the one the codec decodes from. Neither
is wiped by the DAO: a store owns the slices it is given and returns, and an
in-memory store may alias them. Copies the store path makes beyond the codec —
transport frames, the Raft log in memory, the barrier's plaintext input — are
outside this guarantee.

**At rest the record is a value like any other.** The store encrypts it under
the database's barrier before it reaches storage, so the secret is at rest
only as ciphertext. A database on a plaintext barrier (strategy `none`) stores
it in plaintext; the field does not add encryption of its own.

**A secret field is never indexed and never a SQL column.** An `index:` tag or
a compound index naming a secret field fails `dao.New` with
`dao.SecretFieldIndexedError{EntityType, Field}` — an index entry is the
field's plaintext in the clear keyspace. The entity-SQL bridge registers no
column for it, since a result row would read the secret out of protected
memory.

**Encoding is two-pass, and checks itself.** The first pass counts bytes into
a discarding writer; the second writes into a fixed-capacity writer that
refuses to grow. A type whose encoding changes size between the passes is
refused with `dao.SecretEncodingSizeError{Measured, Encoded}` and the partial
record is wiped. Only entity types holding a secret pay for the second pass.

Tests: `pkg/dao/secret_bytes_test.go` (refusals, type inspection, index and
column refusal) and `pkg/dao/secret_bytes_msgpack_test.go` (a DAO round trip
that wipes the decoded secret, byte-equality with a plain `[]byte` field, and
heap-allocation measurements showing decode allocates no copy of the secret
and encode allocates only the record, each beside a control that allocates the
copies and so proves the measurement can fail).

## Entity-to-SQL bridge

### Registry

`entity.Global()` (`pkg/entity`) is a process-wide, thread-safe registry keyed
by entity type name, with `Get`, `List` and `ListForDatabase`. Each
`entity.Registration` holds:

- `EntityType` — table name (e.g., `"users"`); the registry key
- `StructType` — `reflect.Type` for schema derivation
- `Fields` — ordered `FieldMeta` with type info, index flags, PK designation
- `IDFieldJSON` / `IDFieldGo` — JSON and Go names of the primary-key field
- `MarshalFunc` / `UnmarshalFunc` — closures capturing the DAO codec
- `NewFunc` — factory for creating zero-value entities
- `Database` — optional database scope
- `CodecType` — codec identifier string

`Register` is idempotent for the same `EntityType` and struct type and returns `AlreadyRegisteredError` for the same `EntityType` with a different struct type; `dao.New()` ignores that error, so the first registration of a name wins.

### Schema and types

| Go Type | SQL Type |
|---------|----------|
| `string` | `VARCHAR(65535)` |
| `int64`, `int`, `int32`, `int16`, `int8` | `BIGINT` |
| `uint64`, `uint`, `uint32`, `uint16`, `uint8` | `BIGINT UNSIGNED` |
| `float64`, `float32` | `DOUBLE` |
| `bool` | `BOOLEAN` |
| `[]byte` | `BLOB` |
| `time.Time` | `DATETIME` |
| `map`, `struct`, slices other than `[]byte` | `JSON` |
| any other kind | `VARCHAR(65535)` |

Pointer types map as the type they point to (`entity.GoTypeToSQLType`, `pkg/entity/type_mapping.go`). The `_id` column is always `BIGINT UNSIGNED PRIMARY KEY NOT NULL`, mapped to `EntityID()`; the Go field that holds the ID is not repeated as a column. The remaining fields follow `_id` as nullable columns named by their JSON names, in alphabetical order (`buildEntitySchema`). A field that holds a `dao.SecretBytes` is never a column, and the DAO refuses an index on one.

`EntityTable.GetIndexes` offers the SQL planner an indexed field when the index
service holds its index under the name the DAO registered. Without an index
subsystem it offers none and the query scans the table. Offered are JSON-stored
`string`, `*string`, integer and `float64` fields, not the primary key and not a
type with its own JSON or text form. A range that includes `NULL` or the zero
value, and any range but a single value on a case-insensitive index, is answered
by a full scan.

### Codecs

Every codec is a `go-codec` codec reached through `dao.Codec[E]`: entity serialization is selected per DAO via `dao.WithCodec()`, and the collection service encodes documents with `dao.NewDocumentCodec` for the collection's storage codec (one of `dao.DocumentCodecs()`).

`dao.New()` stores `MarshalFunc` and `UnmarshalFunc` closures over its codec in
the registration, so the `EntityTable` returns the same rows under any codec.

### Supported Codecs

`go-codec` compiles JSON, YAML, TOML, MsgPack, BSON and ProtoBuf into every build; only CBOR needs a build tag. `make -s print-build-tags` prints the default set.

| Codec | `dao` constant | Build tag | In the default build | Format |
|-------|----------------|-----------|----------------------|--------|
| JSON | `CodecJSON` | none | yes | Human-readable |
| YAML | `CodecYAML` | none | yes | Human-readable |
| TOML | `CodecTOML` | none | yes | Human-readable |
| MsgPack | `CodecMsgPack` | none | yes | Binary, compact |
| BSON | `CodecBSON` | none | yes | Binary, MongoDB-compatible |
| CBOR | `CodecCBOR` | `codec_cbor` | no | Binary, IoT-friendly |
| ProtoBuf | `CodecProtoBuf` | none | yes | Binary, schema-based |

`dao.New()` returns a `CodecCreationError` for a codec not compiled in, and for `CodecProtoBuf`, which needs a `proto.Message` entity built with `dao.NewProtoBufCodec[E]()` and so has no SQL bridge.

### Database scoping

`dao.WithDatabase` qualifies the DAO's index names (`myapp.users.Email`) and sets the registration's `Database` field. The registry is keyed by entity type name alone, so one process holds one registration per name, whatever its database. A database serves the entities scoped to it and those registered without a database:

- `GetTableNames` lists exactly the entities the database serves, and `GetTableInsensitive` opens exactly these. From any other database a scoped entity is not found, and that database's own relational table or collection of the same name opens instead.
- A built-in table wins over a served entity of the same name, and a served entity wins over a relational table or collection.
- The lookup ignores case. When two entity types differ only in case, the exact name wins.

## Error semantics

| Condition | Behavior | Fails closed? |
|---|---|---|
| `IndexCreate` for a name that exists under the same owner | idempotent success, decided on apply; a create asking for a different value type (`numeric`) rebuilds the index, and one diverging only in field or uniqueness is a no-op (the original wins) | n/a |
| `IndexCreate` or `IndexDrop` for a name another owner holds | `*index.OwnershipError` (409 / `FAILED_PRECONDITION`) | **yes** — refused on apply, never adopted |
| `IndexCreate` for a new name when the shard already holds `index.max_indexes` indexes | `*service.IndexLimitError` (429 / `RESOURCE_EXHAUSTED`) | **yes** — refused at apply, nothing written |
| `IndexCreate` for a new name before the group has enabled `index-catalog` and `index-key-order` | `*feature.NotActiveError` (503 / `UNAVAILABLE`), retryable; an entity registration waits up to 30 seconds first | **yes** — nothing is proposed |
| Query or scan against an unknown index | not-found | **yes** — never silently falls back to a full scan |
| Unique constraint violated on entity write | write refused | **yes** |
| Unknown field in `Where` | `*dao.FieldNotFoundError` from the terminal call | **yes** |
| Non-whitelisted operator | `*dao.UnsupportedOperatorError` from the terminal call | **yes** |
| Missing `index:*` permission | permission denied | **yes** |
| Barrier sealed | refused | **yes** |
| Store maintains no indexes — `RegisterEntityIndexes` | `kvstore.ErrIndexUnsupported`; DAO plans full scans | **yes** — the capability is recorded, results stay correct |
| Store maintains no indexes — `QueryByIndex` / `ScanByIndex` / compound | `kvstore.ErrIndexUnsupported` | **yes** — a named access path cannot be silently substituted |
| Store maintains no indexes — planned `Find().Where(...)` | full scan, correct results | **yes** — no plan routes to an index that does not exist |
| Registration fails for any other reason | DAO construction fails | **yes** |
| DAO `SaveIfAbsent` / `CompareAndSwap` / `DeleteIfMatch` over a store with no atomic write, or one that refused it | `*dao.AtomicWriteUnsupportedError` (matches `kvstore.ErrAtomicWriteUnsupported`; a store refusal stays in the chain) | **yes** — never degrades to `Get`-then-`Save`; any other store error is returned unchanged as outcome-unknown |
| DAO `CompareAndSwap` where `expected`/`next` carry different `EntityID()`s, or either `CompareAndSwap`/`DeleteIfMatch` on an entity with `EntityID() == 0` | `dao.InvalidEntityIDError` | **yes** |
| Store lacks the guarded swap — `CompareAndSwap` | `kvstore.ErrAtomicWriteUnsupported` | **yes** — a read followed by an unguarded put is the race the guard exists to close |
| Guarded verb on an ABSENT key — `CompareAndSwap` / `CompareAndDelete` | `(false, nil)` | **yes** — absence is an outcome, not a failure; an error here cannot be told from a broken store |
| `CompareAndSwap` outcome UNKNOWN (non-nil error) | error, reservation retained by the quota wrapper | **yes** — a Raft proposal can commit and lose its response; releasing would under-count a stored value |
| `Save`/`UnitOfWork.Commit` for a NEW entity (`EntityID() == 0`) whose `DeterministicIDGenerator`-derived ID already names a DIFFERENT stored record (a confirmed collision) | `*dao.IDCollisionError` | **yes** — routed through the store's atomic conditional write, never an unconditional `Put` |
| `Save`/`UnitOfWork.Commit` for a NEW entity whose derived ID already names a record with the SAME natural-key value (the same logical entity) | applied as an update (`CompareAndSwap` against the record just read), no error | n/a — not a collision |
| `Save`'s same-key update path exhausts its bounded retry budget under sustained concurrent writers | `*dao.SaveContentionExhaustedError` | **yes** — never `*dao.IDCollisionError`, which is reserved for a confirmed different natural key |
| `Save` of a NEW entity with a `DeterministicIDGenerator` configured, over a store with no atomic write | `*dao.AtomicWriteUnsupportedError` | **yes** — the same refusal `SaveIfAbsent` gives; `Save` does not silently fall back to an unconditional `Put` for this case |
| `GetByNaturalKey` where the configured `IDGenerator` is not a `DeterministicIDGenerator` | `*dao.UnsupportedIDGeneratorError` | **yes** — there is no deterministic way to derive an ID from a bare value |
| `GetByNaturalKey` where the derived ID names a DIFFERENT entity | `dao.NaturalKeyMismatchError` | **yes** — the mismatched record is never returned |
| `Get(id)`, `Page`, `ForEachPage`, `Delete` | never verify a natural key | n/a — each takes a bare id or an already-loaded entity, never the natural-key value a mismatch would be checked against |
| `dao.New` / `dao.NewCodec` for an entity type holding a `SecretBytes` with any codec but MessagePack | `dao.CodecCreationError` wrapping `dao.SecretCodecUnsupportedError` | **yes** — refused before any record exists |
| `index:` tag or compound index naming a `SecretBytes` field | `dao.SecretFieldIndexedError` from `dao.New` | **yes** |
| `json.Marshal` / `MarshalText` of a `SecretBytes` outside the DAO | `dao.SecretCodecUnsupportedError` (`"json"` / `"text"`) | **yes** |
| Saving an entity whose `SecretBytes` was destroyed | `*secure.NilBufferError` | **yes** — never stored as empty |
| A secret entity's encoding changes size between the measuring and writing pass | `dao.SecretEncodingSizeError`; partial record wiped | **yes** |

**There is one atomic-refusal marker: `kvstore.ErrAtomicWriteUnsupported`.**
Every layer that refuses a guarded write for want of the capability — the
kvstore implementations, `dao.AtomicWriteUnsupportedError`, the database
backends, the service layer, the custodian service and the invitation store —
returns it or matches it under `errors.Is`
(`sdk.ErrInviteAtomicWriteUnsupported` is an alias of it). No package defines
a sentinel of its own beside it: a second spelling of the condition would let
a caller testing one miss a refusal carrying the other. The
marker also matches `kvstore.ErrNotApplied`: a capability refusal happens
before anything commits, so it proves nothing was written and a caller need
not read back to reconcile.

The unknown-index refusal matters: degrading to a full scan would turn a typo
into a silent performance cliff on a production dataset.

## Configuration

Indexes are declared per entity (struct tags) or created through the API. There
is **no per-index configuration through the config file** — per-index
settings are API-only. The index itself is storage-backed
(`index.StoragePebbleIndex`) over whatever `storage.Storage` the database's
engine was built on — memory, file, pebble or objstore — so `storage.backend`
selects the database's store but never a separate index implementation.

`index.max_indexes` caps the secondary indexes one shard holds: the system
shard, each tenant's shard and each dedicated Raft shard count separately, and
every index in the shard counts, whichever database or collection created it.
`0` (the default) is unlimited. `service.IndexService.CreateIndex` carries the
cap in the `IndexCreate` command (a 4-byte trailer after the owner, absent when
uncapped) and reads nothing before proposing. The apply path
(`index.CreateExceedsCap`, in `KVEngine`, `MVCCEngine` and the Pebble store)
counts the indexes the create applies over and refuses a create for a new name
at the cap with a limit refusal result, which the service returns as
`*service.IndexLimitError`; a create naming an index that already exists is not
counted and gets its usual answer. A dropped index frees its slot. Because the
decision is made in log order over replicated state, concurrent creates through
any number of nodes take the last slot exactly once. The cap is
node-local config, but the value applied is the one the proposing node wrote
into the command, so replicas configured differently still apply the same
verdict. A binary from before the cap ignores the field, so the command
carries it only once the group activates `command-caps`
(`featuregate.CommandCaps`); until every replica advertises the feature the
create is proposed uncapped, byte-identical to an older binary's, and the cap
is not enforced. A standalone node gates nothing and carries it at once.

## Persistence

- A relational table's index entries live under
  `__idx:{db}:{tableID}:{generation}:{incarnation}/`. The generation segment is
  the table's current TRUNCATE generation (see `docs/sql/engineering.md`'s
  TRUNCATE TABLE section): it advances on every TRUNCATE, which is what lets a
  truncated table's old index entries be reclaimed as an ordinary
  orphaned-keyspace prefix instead of requiring a synchronous per-entry delete.
  The incarnation segment identifies the index itself: it is allocated when the
  index is created and never handed out twice within the table -- index DDL
  refuses while an `ALTER` rewrite is open, and the rewrite's write-back
  refuses a definition that moved under it, so the counter cannot go back --
  so renaming an index moves nothing and a dropped index's keyspace --
  reclaimed in the background -- can never become a newer index's.
- Compound entries store the concatenated order-preserving encoded field values
  plus the entity key — slightly larger than single-field entries.
- **Compatibility**: the key encoding is part of the on-disk format. Changing it
  requires an index rebuild, not a migration in place.
- **`OpIndexCreate` carries the key scope as a trailing
  `[prefixLen:2 LE][prefix]` block.** A command that ends at the flag byte
  decodes as an empty declared prefix. An index created by such a command
  still gets the namespace half of its scope, because that half is read back
  off the index name.

## Test strategy

- **Unit**: `pkg/index` (tag parsing per tag form, compound definition
  registration, encoding round-trips including the `\x00` escape), `pkg/planner`
  (plan selection for each row of the prefix-matching table, cost comparison).
- **Conformance**: `pkg/index/indextest` holds the numeric-scan, string-scan
  and case-folding contracts as suites. `index.MemoryIndex`,
  `index.StoragePebbleIndex` and `pebbleindex.Index` each run them against
  themselves, so one contract holds every implementation without `pkg/index`
  importing the backends.
- **Security tests** are first-class here: unknown field, non-whitelisted
  operator, and an attempted injection through a value must each be refused.
- **Error tests** per function, happy path plus error path.
- **Integration**: index parity across transports in the standalone stage.
  `pkg/server/lifecycle` drives `kvStoreAdapter` over a REAL `KVEngine`
  (`kv_adapter_real_engine_test.go`), not a mock, for case-insensitivity
  and for a DAO built `WithDatabase`: a mock can
  only show the adapter's `CreateIndex`/`Query` requests were shaped
  correctly, not that the engine actually answers a post-registration write
  with a non-empty result.

## Observability

- Index create and drop are audited through [../audit/](../audit/).
- The planner does not log or report the plan it chose.

## Integration testing

`make integration-test-secondary-indexes` runs this feature's self-spawned integration tests: `index_cli_test.go`, `dao_cluster_test.go` and `index_restart_test.go` (a member of a three-node cluster restarts while the others take writes, and answers the same index queries and unique refusals as they do before any create is sent again). The per-transport accounting, including every gap, is the `secondary-indexes` row of [test/integration/COVERAGE.md](../../test/integration/COVERAGE.md).
