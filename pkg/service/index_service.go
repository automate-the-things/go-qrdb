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
	"context"
	"errors"
	"fmt"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// IndexServicer is an alias for the canonical index.IndexServicer interface.
type IndexServicer = index.IndexServicer

// IndexService implements IndexServicer backed by a QuicRaft host
// running an MVCCStateMachine.
type IndexService struct {
	host    Host
	shardID uint64

	// maxIndexes caps the indexes the shard holds (index.max_indexes); zero
	// is unlimited. It travels in every create command and the apply path
	// enforces it, so it holds across every node serving the shard.
	maxIndexes int
}

// IndexServiceOption configures an IndexService.
type IndexServiceOption func(*IndexService)

// WithMaxIndexes caps the secondary indexes the shard holds at n
// (index.max_indexes). A create past the cap fails with *IndexLimitError;
// zero or less leaves the shard unlimited.
func WithMaxIndexes(n int) IndexServiceOption {
	return func(s *IndexService) { s.maxIndexes = n }
}

// NewIndexService creates a new IndexServicer that operates on the
// specified shard. The shard must be running an MVCCStateMachine
// for index operations to succeed.
func NewIndexService(host Host, shardID uint64, opts ...IndexServiceOption) IndexServicer {
	s := &IndexService{
		host:    host,
		shardID: shardID,
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

// CreateIndex creates a new secondary index through Raft consensus. Under
// index.max_indexes the command carries the cap, and the apply path refuses a
// create for a name not among the shard's indexes once the cap is reached;
// the refusal reaches the caller as *IndexLimitError. A create naming an
// existing index is decided as it would be uncapped.
//
// An index is created only in the form that records its definition in the
// replicated index catalog: in a gated group a create of a new name is refused
// with *feature.NotActiveError, which a caller may retry, until
// featuregate.IndexCatalog and featuregate.IndexKeyOrder are enabled for the
// shard (createWithoutKeyOrder). A host that gates nothing creates at once.
func (s *IndexService) CreateIndex(ctx context.Context, name, fieldName string, config IndexConfig) error {
	// CaseInsensitive is the inverse of the config's CaseSensitive: the wire
	// flag marks the positive claim so an absent bit means case-sensitive,
	// which is what every command written before the flag existed meant
	// (go-qrdb#34).
	keyOrder := s.catalogEnabled() && s.featureEnabled(featuregate.IndexKeyOrder)
	keyOrderRecord := keyOrder && s.featureEnabled(featuregate.IndexKeyOrderRecord)
	if !keyOrder {
		if done, err := s.createWithoutKeyOrder(ctx, name, config); done || err != nil {
			return err
		}
	}
	cmd, err := protocol.EncodeIndexCreateOpts(name, fieldName, protocol.IndexCreateOptions{
		Unique:          config.Unique,
		Sparse:          config.Sparse,
		Numeric:         config.ValueType == index.IndexValueTypeNumeric,
		CaseInsensitive: !config.CaseSensitive,
		// The key scope the caller declared, carried to the apply path so
		// index maintenance is confined to it (go-qrdb#410). A caller that
		// declares nothing gets the scope its index NAME carries, which under
		// a namespaced registry is its own (tenant, database).
		KeyPrefix: config.KeyPrefix,
		// The object whose lifecycle creates the index, recorded by the apply
		// path so a colliding create is refused rather than adopted and an
		// owner's teardown removes only its own indexes (go-qrdb#426).
		Owner: config.Owner,
		// The shard's index cap, decided by the apply path against the index
		// set the create applies over, so two creates proposed through
		// different nodes cannot both take the last slot (go-qrdb#1088).
		MaxIndexes: gatedCommandCap(s.host, s.shardID, s.maxIndexes),
		// A re-create with a different key scope rebuilds the index only
		// once every replica can apply it the same way, and only in the
		// key-order form: a create without KeyOrder backfills from
		// committed storage, so a rescope sharing an Update with the delete
		// of a record it covers indexes the deleted record, where a replica
		// that applies the two in separate Updates does not. A unique
		// rescope also needs the form whose duplicate check reads the apply
		// batch (rescopeCheckReadsBatch). The other forms stay applied as
		// before when replayed, but are never proposed to change a scope;
		// until the shard supports the form a scope-changing re-create
		// keeps the existing index, as an older replica does. A unique
		// numeric create that changes the value type as well still rebuilds
		// at the new scope, and the apply path refuses it over duplicates.
		Rescope: indexRescope(s.host, s.shardID) && keyOrder &&
			(!config.Unique || rescopeCheckReadsBatch(config, keyOrderRecord)),
		// The definition goes into the replicated index catalog only once
		// every member of the group writes it (featuregate.IndexCatalog).
		Catalog: s.catalogEnabled(),
		// A text index is built with its entries in value order only once
		// every member of the group writes and reads that encoding
		// (featuregate.IndexKeyOrder), and only by a create that records
		// its definition in the catalog too: a fresh engine reads the
		// ordered entries only through the recorded definition, so the
		// engines build at the raw encoding a key-order create without it
		// (go-qrdb#2601).
		KeyOrder: keyOrder,
		// The revised key-order form (one-way rebuild that keeps the
		// definition, entries staged with their catalog record) is proposed
		// only once every member applies it alike
		// (featuregate.IndexKeyOrderRecord); until then a key-order create
		// applies the earlier rules on every member.
		KeyOrderRecord: keyOrderRecord,
		// A unique revised create over records holding a value twice is
		// refused only once every member refuses it alike
		// (featuregate.IndexKeyOrderUnique); until then every member skips
		// the duplicate, as the release that introduced KeyOrderRecord does.
		KeyOrderUnique: keyOrderRecord && s.featureEnabled(featuregate.IndexKeyOrderUnique),
		// The strict unique form (a create over duplicate values refused,
		// no entry skipped) is proposed only with the revised form and once
		// every member applies it alike (featuregate.IndexUniqueStrict);
		// until then a revised create applies the rules of the release
		// before it on every member. Every text create carries
		// it, unique or not: a same-owner re-create keeps the existing
		// definition's uniqueness, so one asking for none -- the default --
		// re-creates a unique index as unique, and the apply handler, which
		// knows the retained definition, decides whether there is
		// uniqueness to check. A numeric create has no value-ordered
		// uniqueness, so it keeps the KeyOrderRecord form alone.
		UniqueStrict: keyOrderRecord && config.ValueType != index.IndexValueTypeNumeric &&
			s.featureEnabled(featuregate.IndexUniqueStrict),
		// A new index whose entries would share a key range with an index
		// the shard holds ("a" beside "a:b") is refused only once every
		// member refuses it alike (featuregate.IndexNameRanges); until then
		// every member creates it, as the release before does (go-qrdb#2753).
		NameRanges: s.featureEnabled(featuregate.IndexNameRanges),
		// A rebuild of an index that already shares a range is refused only
		// once every member refuses it alike
		// (featuregate.IndexNameRangesRebuild): a release that has NameRanges
		// alone rebuilds it (go-qrdb#2825).
		NameRangesRebuild: s.featureEnabled(featuregate.IndexNameRangesRebuild),
	})
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	return s.proposeIndexCommand(ctx, config.Owner, cmd)
}

// indexRescope reports whether an index create is proposed with the rescope
// flag: on a gated host only once featuregate.IndexRescope is enabled for the
// shard, since an older replica keeps the existing index for a scope-changing
// re-create; a standalone or embedded host gets it at once.
func indexRescope(host Host, shardID uint64) bool {
	if gated, ok := host.(FeatureGatedHost); ok && !gated.FeatureEnabled(shardID, featuregate.IndexRescope) {
		return false
	}
	return true
}

// rescopeCheckReadsBatch reports whether the duplicate check of a unique
// rescope of config reads the records its backfill reads, the apply batch, on
// every state machine. On the Pebble state machine only the revised
// key-order form's does, and that form covers text indexes alone: any other
// unique rescope checks committed storage, so whether it is refused would
// depend on how the entries before it were grouped into Updates.
func rescopeCheckReadsBatch(config IndexConfig, keyOrderRecord bool) bool {
	return keyOrderRecord && config.ValueType != index.IndexValueTypeNumeric
}

// createWithoutKeyOrder decides, ahead of the proposal, a create the group
// cannot be asked to apply in the key-order form. Without that form a create
// of an index of the other value type rebuilds it from committed storage, at
// whatever scope it asks for and without the rescope flag: a rebuild sharing
// an Update with the delete of a record it covers would index the deleted
// record on one replica and not on another that applies the two in separate
// Updates. No member of such a group can be told by the command to refuse
// that rebuild in log order, so the proposer proposes no create that can
// become one:
//
//   - a create naming an index another owner holds is refused with
//     *index.OwnershipError, as the apply path refuses it, ahead of any
//     value-type refusal;
//   - a create naming an index of the other value type is refused with
//     *feature.NotActiveError;
//   - a create naming an index of its own value type is answered without a
//     proposal (done): without the key-order form the apply path keeps such
//     an index as it is, so the proposal could only be a no-op, or become a
//     type change were the name dropped and created again ahead of it;
//   - a create of a name no index holds is refused with
//     *feature.NotActiveError, whichever value type it asks for: applied
//     without the key-order form it would leave an index whose definition the
//     index catalog does not record, which a member that restarts or recovers
//     from a snapshot no longer holds (go-qrdb#3422).
//
// A text create on a shard with no index subsystem is proposed, and the
// proposal reports the missing subsystem: waiting for a feature would not
// give it one.
//
// A state machine that does not know index.IndexDefinitionRequest is asked
// whether an index holds the name instead (indexExists). That tells neither the
// owner nor a value type to rely on, so a create of a held name is refused with
// *CapabilityUnsupportedError: a proposal could become a type change, success
// or a value-type refusal could hide that another owner holds the name, and
// no retry changes the answer. Any other failure of the definition read is
// returned: a create is never decided on a read that did not answer.
func (s *IndexService) createWithoutKeyOrder(ctx context.Context, name string, config IndexConfig) (bool, error) {
	wantNumeric := config.ValueType == index.IndexValueTypeNumeric
	result, err := s.host.SyncRead(ctx, s.shardID, IndexDefinitionRequest{IndexName: name})
	if err == nil {
		def, ok := result.(index.IndexDefinition)
		if !ok {
			return false, &unexpectedResultTypeError{}
		}
		if index.CheckCreateOwner(name, def.Owner, config.Owner) != nil {
			return false, &index.OwnershipError{Name: name, Owner: def.Owner, Requested: config.Owner}
		}
		if (def.ValueType == index.IndexValueTypeNumeric) != wantNumeric {
			return false, s.keyOrderNotActive()
		}
		return true, nil
	}
	var unconfigured *statemachine.ServiceNotConfiguredError
	if errors.As(err, &unconfigured) && !wantNumeric {
		return false, nil
	}
	if !indexMissing(err) {
		if !unsupportedIndexQuery(err) {
			return false, s.translateReadError(err)
		}
		exists, err := s.indexExists(ctx, name)
		if err != nil {
			return false, err
		}
		if exists {
			return false, &CapabilityUnsupportedError{Message: fmt.Sprintf(
				"index: %q already exists and this shard's state machine cannot report its owner and value type, so it cannot be created again", name)}
		}
	}
	return false, s.keyOrderNotActive()
}

// indexMissing reports whether err answers an index read for a name no index
// holds, or a shard with no index subsystem (whose proposal reports it).
func indexMissing(err error) bool {
	var missing *index.NotFoundError
	var unconfigured *statemachine.ServiceNotConfiguredError
	return errors.As(err, &missing) || errors.As(err, &unconfigured)
}

// unsupportedIndexQuery reports whether err is a state machine's refusal of a
// query type it does not know, as opposed to a failure of a read it does.
func unsupportedIndexQuery(err error) bool {
	var unsupported unsupportedQueryTypeErr
	if errors.As(err, &unsupported) {
		return unsupported.UnsupportedQueryType()
	}
	var incomplete *statemachine.IncompleteDataError
	return errors.As(err, &incomplete) && incomplete.Reason == "unsupported query type"
}

// indexExists reports whether an index holds name, through an empty scan of
// it: any answer but a missing index means one does, a numeric index's
// refusal of the bound included.
func (s *IndexService) indexExists(ctx context.Context, name string) (bool, error) {
	bound := []byte("0")
	_, err := s.host.SyncRead(ctx, s.shardID, IndexScanRequest{IndexName: name, Start: bound, End: bound})
	var badBound *index.InvalidNumericBoundError
	switch {
	case err == nil, errors.As(err, &badBound):
		return true, nil
	case indexMissing(err):
		return false, nil
	default:
		return false, s.translateReadError(err)
	}
}

// keyOrderNotActive is the refusal of a create only the key-order form could
// apply alike on every member: the feature that form waits for.
func (s *IndexService) keyOrderNotActive() error {
	missing := featuregate.IndexKeyOrder
	if !s.catalogEnabled() {
		missing = featuregate.IndexCatalog
	}
	return &feature.NotActiveError{Feature: missing, ShardID: s.shardID}
}

// featureEnabled reports whether a command proposed now may rely on f: on a
// host that gates no features (a standalone node, the only replica) always,
// on a gated group only once f is active on the shard.
func (s *IndexService) featureEnabled(f feature.Feature) bool {
	if gated, ok := s.host.(FeatureGatedHost); ok && !gated.FeatureEnabled(s.shardID, f) {
		return false
	}
	return true
}

// catalogEnabled reports whether a create proposed now records its
// definition in the index catalog: on a host that gates no features (a
// standalone node, the only replica) always, on a gated group only once
// featuregate.IndexCatalog is active on the shard, so no replica writes a
// catalog record another replica would not.
func (s *IndexService) catalogEnabled() bool {
	if gated, ok := s.host.(FeatureGatedHost); ok && !gated.FeatureEnabled(s.shardID, featuregate.IndexCatalog) {
		return false
	}
	return true
}

// DropIndex removes a secondary index through Raft consensus, whoever
// created it. It is the explicit index API's drop and the one a whole-scope
// teardown (DROP DATABASE, tenant deletion) issues: those remove everything in
// their scope, and ownership is not theirs to consult.
func (s *IndexService) DropIndex(ctx context.Context, name string) error {
	// The drop clears the index's entries in the apply batch only once every
	// member of the group does (featuregate.IndexCatalog); before that it
	// clears them as a member that predates the catalog does.
	cmd, err := protocol.EncodeIndexDropOpts(name, protocol.IndexDropOptions{Catalog: s.catalogEnabled()})
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	return s.proposeIndexCommand(ctx, "", cmd)
}

// DropOwnedIndex removes a secondary index through Raft consensus only when
// it is recorded under owner. The decision is taken on the apply path, in the
// same step as the removal, so no create can land between a check and the
// drop (go-qrdb#426).
func (s *IndexService) DropOwnedIndex(ctx context.Context, name, owner string) error {
	cmd, err := protocol.EncodeIndexDropOpts(name, protocol.IndexDropOptions{CheckOwner: true, Owner: owner, Catalog: s.catalogEnabled()})
	if err != nil {
		return &EncodeRequestError{Err: err}
	}
	return s.proposeIndexCommand(ctx, owner, cmd)
}

// proposeIndexCommand proposes an index create or drop and decodes its
// result. requested is the owner the command claims, reported on an ownership
// refusal.
func (s *IndexService) proposeIndexCommand(ctx context.Context, requested string, cmd []byte) error {
	result, err := propose(ctx, s.host, s.shardID, cmd)
	if err != nil {
		return translateProposeError(err)
	}
	// An ownership refusal is decoded ahead of the generic result check so it
	// arrives as its own type: a collection teardown leaves an index it does
	// not own in place, and it must not have to read message text to know.
	if name, owner, ok := protocol.DecodeIndexOwnershipError(result.Data); ok {
		return &index.OwnershipError{Name: name, Owner: owner, Requested: requested}
	}
	// The state machine encodes a not-configured subsystem into the RESULT
	// rather than returning it to Raft, so discarding the result reports a
	// missing subsystem as success (go-qrdb#62).
	if resultErr := checkResultError(result); resultErr != nil {
		return resultErr
	}
	return nil
}

// Query returns entity IDs matching an exact value in the specified index.
func (s *IndexService) Query(ctx context.Context, indexName string, value []byte) ([][]byte, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, IndexQueryRequest{
		IndexName: indexName,
		Value:     value,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	ids, ok := result.([][]byte)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return ids, nil
}

// Scan returns entries in the specified index within the value range [start, end).
func (s *IndexService) Scan(ctx context.Context, indexName string, start, end []byte) (map[string][][]byte, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, IndexScanRequest{
		IndexName: indexName,
		Start:     start,
		End:       end,
	})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	entries, ok := result.(map[string][][]byte)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return entries, nil
}

// Page returns one page of the specified index via a linearizable read. The
// limit is checked before the read, so a page outside the maximum costs none.
func (s *IndexService) Page(ctx context.Context, req index.IndexPageRequest) (*index.Page, error) {
	if err := index.ValidatePageLimit(req.Limit); err != nil {
		return nil, err
	}
	result, err := s.host.SyncRead(ctx, s.shardID, req)
	if err != nil {
		return nil, s.translateReadError(err)
	}

	page, ok := result.(*index.Page)
	if !ok || page == nil {
		return nil, &unexpectedResultTypeError{}
	}
	return page, nil
}

// ListIndexes returns the names of all registered indexes via a linearizable read.
func (s *IndexService) ListIndexes(ctx context.Context) ([]string, error) {
	result, err := s.host.SyncRead(ctx, s.shardID, IndexListRequest{})
	if err != nil {
		return nil, s.translateReadError(err)
	}

	names, ok := result.([]string)
	if !ok {
		return nil, &unexpectedResultTypeError{}
	}
	return names, nil
}

// translateReadError converts QuicRaft read errors to service-level
// typed errors.
func (s *IndexService) translateReadError(err error) error {
	var nle *quicraft.NotLeaderError
	if errors.As(err, &nle) {
		return &NotLeaderError{
			ShardID:       nle.ShardID,
			LeaderID:      nle.LeaderID,
			LeaderAddress: nle.LeaderAddress,
		}
	}
	// A state machine built without the index subsystem is a missing
	// capability, not a failed read: the index is an optional accelerator,
	// and a caller that can scan instead needs to be able to tell the two
	// apart. See SubsystemNotConfiguredError.
	var snc *statemachine.ServiceNotConfiguredError
	if errors.As(err, &snc) {
		return &SubsystemNotConfiguredError{Subsystem: snc.Service}
	}
	// A query naming an index that was never created, or was dropped, is a
	// lookup that missed: every transport reports it NotFound, not as a
	// failed read.
	var inf *index.NotFoundError
	if errors.As(err, &inf) {
		return &IndexNotFoundError{Name: inf.Name}
	}
	return &ReadError{Err: err}
}
