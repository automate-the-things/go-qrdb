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
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// indexRegistryHost is a shard whose apply path decides index.max_indexes the
// way the engines do: against the index set each create applies over, one
// command at a time in log order (mu stands in for the log). Its proposals
// can be held at a barrier so creates from several nodes are all in flight
// before the first one applies.
type indexRegistryHost struct {
	mockHost
	mu      sync.Mutex
	names   []string
	reads   atomic.Int32
	caps    []uint32
	barrier *sync.WaitGroup
	// rescopes records the Rescope flag of every create proposed.
	rescopes []bool
}

func newIndexRegistryHost(names ...string) *indexRegistryHost {
	h := &indexRegistryHost{names: names}
	h.syncReadFn = func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
		h.reads.Add(1)
		if scan, ok := query.(IndexScanRequest); ok {
			return h.scan(scan)
		}
		if def, ok := query.(IndexDefinitionRequest); ok {
			return h.definition(def)
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		return slices.Clone(h.names), nil
	}
	h.syncProposeFn = func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		if h.barrier != nil {
			h.barrier.Done()
			h.barrier.Wait()
		}
		name, _, opts, err := protocol.DecodeIndexCreateOpts(cmd[1:])
		if err != nil {
			return sm.Result{}, err
		}
		h.mu.Lock()
		defer h.mu.Unlock()
		h.caps = append(h.caps, opts.MaxIndexes)
		h.rescopes = append(h.rescopes, opts.Rescope)
		exists := slices.Contains(h.names, name)
		if index.CreateExceedsCap(exists, len(h.names), opts.MaxIndexes) {
			return sm.Result{Data: protocol.EncodeLimitRefusal(protocol.LimitIndexes, opts.MaxIndexes)}, nil
		}
		if !exists {
			h.names = append(h.names, name)
		}
		return sm.Result{Value: 1}, nil
	}
	return h
}

// scan answers an index scan as the engines do for an index holding no
// entries: a name in names is a text index, any other is not found.
func (h *indexRegistryHost) scan(req IndexScanRequest) (interface{}, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Contains(h.names, req.IndexName) {
		return nil, &index.NotFoundError{Name: req.IndexName}
	}
	return map[string][][]byte{}, nil
}

// definition answers an index definition read as the engines do: a name in
// names is a text index of the explicit index API, any other is not found.
func (h *indexRegistryHost) definition(req IndexDefinitionRequest) (interface{}, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if !slices.Contains(h.names, req.IndexName) {
		return nil, &index.NotFoundError{Name: req.IndexName}
	}
	return index.IndexDefinition{ValueType: index.IndexValueTypeString}, nil
}

func (h *indexRegistryHost) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.names)
}

func (h *indexRegistryHost) proposedCaps() []uint32 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.caps)
}

func (h *indexRegistryHost) proposedRescopes() []bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.rescopes)
}

func TestWithMaxIndexes_SetsTheCap(t *testing.T) {
	svc := NewIndexService(newIndexRegistryHost(), 1, WithMaxIndexes(3)).(*IndexService)
	if svc.maxIndexes != 3 {
		t.Fatalf("maxIndexes = %d, want 3", svc.maxIndexes)
	}
}

func TestWithMaxIndexes_NoOptionIsUnlimited(t *testing.T) {
	svc := NewIndexService(newIndexRegistryHost(), 1).(*IndexService)
	if svc.maxIndexes != 0 {
		t.Fatalf("maxIndexes = %d, want 0 (unlimited)", svc.maxIndexes)
	}
}

func TestIndexService_CreateIndex_CarriesTheCapInTheCommand(t *testing.T) {
	host := newIndexRegistryHost()
	svc := NewIndexService(host, 1, WithMaxIndexes(7))
	if err := svc.CreateIndex(context.Background(), "a", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if got := host.proposedCaps(); !slices.Equal(got, []uint32{7}) {
		t.Fatalf("proposed caps = %v, want [7]", got)
	}
}

// The rescope flag is proposed only once featuregate.IndexRescope is enabled
// for the shard on a gated host, and at once on an ungated one: an older
// replica keeps the existing index for a scope-changing re-create.
func TestIndexService_CreateIndex_RescopeFollowsTheFeatureGate(t *testing.T) {
	for name, c := range map[string]struct {
		host interface {
			Host
			proposedRescopes() []bool
		}
		want bool
	}{
		"gated off": {host: &featureSetIndexHost{
			indexRegistryHost: newIndexRegistryHost(),
			active:            []feature.Feature{featuregate.IndexKeyOrder, featuregate.IndexCatalog},
		}, want: false},
		"gated on": {host: &capsGatedIndexHost{indexRegistryHost: newIndexRegistryHost(), active: true}, want: true},
		"ungated":  {host: newIndexRegistryHost(), want: true},
	} {
		t.Run(name, func(t *testing.T) {
			svc := NewIndexService(c.host, 1)
			if err := svc.CreateIndex(context.Background(), "a", "f", IndexConfig{KeyPrefix: "member/"}); err != nil {
				t.Fatalf("CreateIndex: %v", err)
			}
			if got := c.host.proposedRescopes(); !slices.Equal(got, []bool{c.want}) {
				t.Fatalf("proposed Rescope = %v, want [%v]", got, c.want)
			}
		})
	}
	gated := &capsGatedIndexHost{indexRegistryHost: newIndexRegistryHost(), active: true}
	if err := NewIndexService(gated, 1).CreateIndex(context.Background(), "a", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex: %v", err)
	}
	if !slices.Contains(gated.asked, featuregate.IndexRescope) {
		t.Fatalf("asked %v, want %s", gated.asked, featuregate.IndexRescope)
	}
}

// featureSetIndexHost is an indexRegistryHost on a gated group where only
// the features in active are enabled for the shard.
type featureSetIndexHost struct {
	*indexRegistryHost
	active []feature.Feature
	asked  []feature.Feature
}

func (h *featureSetIndexHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	h.asked = append(h.asked, f)
	return slices.Contains(h.active, f)
}

var _ FeatureGatedHost = (*featureSetIndexHost)(nil)

// The rescope flag is proposed only in the key-order form: an unflagged create
// backfills from committed storage, so a rescope sharing an Update with the
// delete of a record it covers would index the deleted record on one replica
// and not on another that applies the two in separate Updates. Until that form
// is enabled the create of a new name is refused and nothing is proposed.
func TestIndexService_CreateIndex_RescopeOnlyInTheKeyOrderForm(t *testing.T) {
	for name, c := range map[string]struct {
		active  []feature.Feature
		missing feature.Feature
	}{
		"rescope without key order":          {active: []feature.Feature{featuregate.IndexRescope, featuregate.IndexCatalog}, missing: featuregate.IndexKeyOrder},
		"rescope and key order, no catalog":  {active: []feature.Feature{featuregate.IndexRescope, featuregate.IndexKeyOrder}, missing: featuregate.IndexCatalog},
		"rescope, key order and the catalog": {active: []feature.Feature{featuregate.IndexRescope, featuregate.IndexKeyOrder, featuregate.IndexCatalog}},
	} {
		t.Run(name, func(t *testing.T) {
			host := &featureSetIndexHost{indexRegistryHost: newIndexRegistryHost(), active: c.active}
			err := NewIndexService(host, 1).CreateIndex(context.Background(), "a", "f", IndexConfig{KeyPrefix: "member/"})
			if c.missing != "" {
				var inactive *feature.NotActiveError
				if !errors.As(err, &inactive) || inactive.Feature != c.missing {
					t.Fatalf("CreateIndex = %v, want *feature.NotActiveError for %s", err, c.missing)
				}
				if got := host.proposedRescopes(); len(got) != 0 {
					t.Fatalf("proposed Rescope = %v, want no proposal", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("CreateIndex: %v", err)
			}
			if got := host.proposedRescopes(); !slices.Equal(got, []bool{true}) {
				t.Fatalf("proposed Rescope = %v, want [true]", got)
			}
		})
	}
}

func TestIndexService_CreateIndex_RefusesPastMaxIndexes(t *testing.T) {
	host := newIndexRegistryHost("a", "b")
	svc := NewIndexService(host, 1, WithMaxIndexes(2))
	err := svc.CreateIndex(context.Background(), "c", "f", IndexConfig{})
	var le *IndexLimitError
	if !errors.As(err, &le) || le.Max != 2 {
		t.Fatalf("CreateIndex past the cap = %v, want *IndexLimitError{Max: 2}", err)
	}
	if host.count() != 2 {
		t.Fatalf("indexes = %d, want 2", host.count())
	}
}

func TestIndexService_CreateIndex_AdmitsUnderMaxIndexes(t *testing.T) {
	host := newIndexRegistryHost("a")
	svc := NewIndexService(host, 1, WithMaxIndexes(2))
	if err := svc.CreateIndex(context.Background(), "b", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex under the cap: %v", err)
	}
	if host.count() != 2 {
		t.Fatalf("indexes = %d, want 2", host.count())
	}
}

func TestIndexService_CreateIndex_ExistingNameAtTheCapIsAdmitted(t *testing.T) {
	host := newIndexRegistryHost("a", "b")
	svc := NewIndexService(host, 1, WithMaxIndexes(2))
	if err := svc.CreateIndex(context.Background(), "a", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex naming an existing index at the cap: %v", err)
	}
}

// The cap is the apply path's to decide: the service reads nothing ahead of
// the proposal, capped or not.
func TestIndexService_CreateIndex_ReadsNothingBeforeProposing(t *testing.T) {
	for _, maxIndexes := range []int{0, 1} {
		host := newIndexRegistryHost()
		svc := NewIndexService(host, 1, WithMaxIndexes(maxIndexes))
		if err := svc.CreateIndex(context.Background(), "a", "f", IndexConfig{}); err != nil {
			t.Fatalf("max %d: CreateIndex: %v", maxIndexes, err)
		}
		if n := host.reads.Load(); n != 0 {
			t.Fatalf("max %d: CreateIndex read the index list %d times, want 0", maxIndexes, n)
		}
	}
}

// Two nodes serving one shard each propose a create for its last slot, and
// both proposals are in flight before either applies -- the interleaving a
// check in the service ahead of the proposal admitted twice (go-qrdb#1088).
// The apply path admits exactly one.
func TestIndexService_CreateIndex_CreatesThroughTwoNodesTakeTheLastSlotOnce(t *testing.T) {
	host := newIndexRegistryHost()
	host.barrier = &sync.WaitGroup{}
	nodes := []IndexServicer{
		NewIndexService(host, 1, WithMaxIndexes(1)),
		NewIndexService(host, 1, WithMaxIndexes(1)),
	}
	host.barrier.Add(len(nodes))
	errs := make(chan error, len(nodes))
	var wg sync.WaitGroup
	for i, node := range nodes {
		wg.Add(1)
		go func(i int, node IndexServicer) {
			defer wg.Done()
			errs <- node.CreateIndex(context.Background(), []string{"x", "y"}[i], "f", IndexConfig{})
		}(i, node)
	}
	wg.Wait()
	close(errs)
	var admitted, refused int
	for err := range errs {
		var le *IndexLimitError
		switch {
		case err == nil:
			admitted++
		case errors.As(err, &le):
			refused++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if admitted != 1 || refused != 1 || host.count() != 1 {
		t.Fatalf("admitted %d, refused %d, indexes %d; want 1, 1, 1", admitted, refused, host.count())
	}
}

func TestIndexLimitError_NamesTheCap(t *testing.T) {
	if got, want := (&IndexLimitError{Max: 64}).Error(), "service: index limit reached: max_indexes 64"; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

func TestCommandCap(t *testing.T) {
	for n, want := range map[int]uint32{-1: 0, 0: 0, 5: 5, 1 << 40: 1<<32 - 1} {
		if got := commandCap(n); got != want {
			t.Fatalf("commandCap(%d) = %d, want %d", n, got, want)
		}
	}
}

// keyOrderOffHost is a gated shard on which no index feature is active, so a
// create is proposed without the key-order form. Its apply path keeps each
// index's owner and value type in log order (mu stands in for the log) and
// records every create that applies over an index of the other value type: the
// rebuild from committed storage that replicas can apply differently.
type keyOrderOffHost struct {
	mockHost
	mu          sync.Mutex
	defs        map[string]index.IndexDefinition
	proposed    int
	typeChanges []string
	// readBarrier, when set, holds each of the first barrierCount deciding reads until
	// all of them are in flight, so creates through several nodes all read
	// the shard before any proposes.
	readBarrier  *sync.WaitGroup
	barrierCount int32
	barrierReads atomic.Int32
	// noDefinitionRead answers index.IndexDefinitionRequest as a state
	// machine that does not know it.
	noDefinitionRead bool
	// definitionErr and scanErr, when set, fail that read.
	definitionErr error
	scanErr       error
	// afterRead, when set, runs once after the deciding read is answered: the
	// commands that commit between a create's read and its proposal.
	afterRead func()
}

func newKeyOrderOffHost(defs map[string]index.IndexDefinition) *keyOrderOffHost {
	h := &keyOrderOffHost{defs: defs}
	h.syncReadFn = func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
		result, err := h.read(query)
		// The deciding read is the one a create acts on: the definition read,
		// or the scan that follows a refused one.
		if _, scan := query.(IndexScanRequest); h.noDefinitionRead && !scan {
			return result, err
		}
		if after := h.afterRead; after != nil {
			h.afterRead = nil
			after()
		}
		if h.readBarrier != nil && h.barrierReads.Add(1) <= h.barrierCount {
			h.readBarrier.Done()
			h.readBarrier.Wait()
		}
		return result, err
	}
	h.syncProposeFn = func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		return h.apply(cmd)
	}
	return h
}

// read answers a read as the shard's state machine does at this point of the
// log.
func (h *keyOrderOffHost) read(query interface{}) (interface{}, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch q := query.(type) {
	case IndexDefinitionRequest:
		if h.noDefinitionRead {
			return nil, &statemachine.IncompleteDataError{Reason: "unsupported query type"}
		}
		if h.definitionErr != nil {
			return nil, h.definitionErr
		}
		def, ok := h.defs[q.IndexName]
		if !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return def, nil
	case IndexScanRequest:
		if h.scanErr != nil {
			return nil, h.scanErr
		}
		def, ok := h.defs[q.IndexName]
		if !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		if def.ValueType == index.IndexValueTypeNumeric {
			return nil, &index.InvalidNumericBoundError{}
		}
		return map[string][][]byte{}, nil
	}
	return nil, errors.New("unexpected read")
}

// apply applies a create as the shard's apply path does without the key-order
// form, recording a type change.
func (h *keyOrderOffHost) apply(cmd []byte) (sm.Result, error) {
	name, _, opts, err := protocol.DecodeIndexCreateOpts(cmd[1:])
	if err != nil {
		return sm.Result{}, err
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.proposed++
	want := index.IndexValueTypeString
	if opts.Numeric {
		want = index.IndexValueTypeNumeric
	}
	if def, ok := h.defs[name]; ok {
		if def.Owner != opts.Owner {
			return sm.Result{Data: protocol.EncodeIndexOwnershipError(name, def.Owner)}, nil
		}
		if def.ValueType != want {
			h.typeChanges = append(h.typeChanges, name)
		}
	}
	h.defs[name] = index.IndexDefinition{Owner: opts.Owner, ValueType: want}
	return sm.Result{Value: 1}, nil
}

func (h *keyOrderOffHost) FeatureEnabled(uint64, feature.Feature) bool { return false }

var _ FeatureGatedHost = (*keyOrderOffHost)(nil)

// Two creates of one name with different value types, read through two nodes
// before either is proposed, cannot both reach the log: whichever committed
// second would rebuild the index as the other type from committed storage.
// Without the key-order form neither is proposed: a create of a missing name
// waits for the feature, whatever its value type.
func TestIndexService_CreateIndex_KeyOrderOff_TwoOutstandingCreatesKeepTheValueType(t *testing.T) {
	for _, definitionRead := range []bool{true, false} {
		host := newKeyOrderOffHost(map[string]index.IndexDefinition{})
		host.noDefinitionRead = !definitionRead
		host.readBarrier = &sync.WaitGroup{}
		host.readBarrier.Add(2)
		host.barrierCount = 2
		configs := []IndexConfig{{}, {ValueType: index.IndexValueTypeNumeric}}
		errs := make([]error, len(configs))
		var wg sync.WaitGroup
		for i, config := range configs {
			wg.Add(1)
			go func(i int, config IndexConfig) {
				defer wg.Done()
				errs[i] = NewIndexService(host, 1).CreateIndex(context.Background(), "a", "f", config)
			}(i, config)
		}
		wg.Wait()
		for i, kind := range []string{"text", "numeric"} {
			var notActive *feature.NotActiveError
			if !errors.As(errs[i], &notActive) {
				t.Fatalf("definition read %v: %s create = %v, want *feature.NotActiveError", definitionRead, kind, errs[i])
			}
		}
		if len(host.typeChanges) != 0 || host.proposed != 0 {
			t.Fatalf("definition read %v: proposed %d, type changes %v; want neither", definitionRead, host.proposed, host.typeChanges)
		}
	}
}

// A create naming an index another owner holds is refused for its owner, as
// the apply path refuses it, whatever its value type: the value-type refusal
// never masks the permanent name conflict the IndexServicer contract reports
// as *index.OwnershipError.
func TestIndexService_CreateIndex_KeyOrderOff_OwnershipBeforeValueType(t *testing.T) {
	for _, valueType := range []index.IndexValueType{index.IndexValueTypeNumeric, index.IndexValueTypeString} {
		host := newKeyOrderOffHost(map[string]index.IndexDefinition{
			"a": {Owner: "collection:x", ValueType: index.IndexValueTypeString},
		})
		err := NewIndexService(host, 1).CreateIndex(context.Background(), "a", "f", IndexConfig{ValueType: valueType, Owner: "collection:y"})
		var owned *index.OwnershipError
		if !errors.As(err, &owned) || owned.Owner != "collection:x" || owned.Requested != "collection:y" {
			t.Fatalf("value type %v: CreateIndex = %v, want *index.OwnershipError{Owner: collection:x, Requested: collection:y}", valueType, err)
		}
		if host.proposed != 0 {
			t.Fatalf("value type %v: proposed %d creates, want 0", valueType, host.proposed)
		}
	}
}

// A re-create of an index of its own value type under its own owner, which
// the apply path keeps as it is without the key-order form, succeeds without
// a proposal that a drop and create of the name ahead of it could turn into
// a type change; one of the other value type waits for the feature.
func TestIndexService_CreateIndex_KeyOrderOff_ReCreate(t *testing.T) {
	host := newKeyOrderOffHost(map[string]index.IndexDefinition{
		"n": {Owner: "o", ValueType: index.IndexValueTypeNumeric},
		"s": {Owner: "o", ValueType: index.IndexValueTypeString},
	})
	svc := NewIndexService(host, 1)
	numeric := IndexConfig{ValueType: index.IndexValueTypeNumeric, Owner: "o"}
	if err := svc.CreateIndex(context.Background(), "n", "f", numeric); err != nil {
		t.Fatalf("numeric re-create: %v", err)
	}
	if err := svc.CreateIndex(context.Background(), "s", "f", IndexConfig{Owner: "o"}); err != nil {
		t.Fatalf("text re-create: %v", err)
	}
	for name, config := range map[string]IndexConfig{"n": {Owner: "o"}, "s": numeric} {
		var notActive *feature.NotActiveError
		if err := svc.CreateIndex(context.Background(), name, "f", config); !errors.As(err, &notActive) {
			t.Fatalf("%s: type-changing re-create = %v, want *feature.NotActiveError", name, err)
		}
	}
	if host.proposed != 0 {
		t.Fatalf("proposed %d creates, want 0", host.proposed)
	}
}

// A state machine that does not know the definition read cannot tell a
// held name's owner or value type, so every create of one -- same or other
// owner, same or other value type -- is refused as unsupported, never as an
// unavailable feature a retry could wait for, and never proposed.
func TestIndexService_CreateIndex_KeyOrderOff_NoDefinitionReadRefusesHeldNames(t *testing.T) {
	for _, held := range []index.IndexValueType{index.IndexValueTypeNumeric, index.IndexValueTypeString} {
		for _, asked := range []index.IndexValueType{index.IndexValueTypeNumeric, index.IndexValueTypeString} {
			for _, owner := range []string{"collection:x", "collection:y"} {
				host := newKeyOrderOffHost(map[string]index.IndexDefinition{"a": {Owner: "collection:x", ValueType: held}})
				host.noDefinitionRead = true
				err := NewIndexService(host, 1).CreateIndex(context.Background(), "a", "f", IndexConfig{ValueType: asked, Owner: owner})
				var unsupported *CapabilityUnsupportedError
				if !errors.As(err, &unsupported) {
					t.Errorf("held %v, asked %v, owner %s: CreateIndex = %v, want *CapabilityUnsupportedError", held, asked, owner, err)
				}
				if host.proposed != 0 {
					t.Errorf("held %v, asked %v, owner %s: proposed %d creates, want 0", held, asked, owner, host.proposed)
				}
			}
		}
	}
}

// A numeric index dropped and created again as text between a numeric
// re-create's read and its proposal is not rebuilt as numeric, whether or not
// the state machine answers the definition read.
func TestIndexService_CreateIndex_KeyOrderOff_DropAndReCreateAfterTheRead(t *testing.T) {
	numeric := index.IndexDefinition{Owner: "o", ValueType: index.IndexValueTypeNumeric}
	text := index.IndexDefinition{Owner: "o", ValueType: index.IndexValueTypeString}
	for _, definitionRead := range []bool{true, false} {
		host := newKeyOrderOffHost(map[string]index.IndexDefinition{"a": numeric})
		host.noDefinitionRead = !definitionRead
		host.afterRead = func() {
			host.mu.Lock()
			defer host.mu.Unlock()
			host.defs["a"] = text
		}
		err := NewIndexService(host, 1).CreateIndex(context.Background(), "a", "f", IndexConfig{ValueType: index.IndexValueTypeNumeric, Owner: "o"})
		if definitionRead && err != nil {
			t.Errorf("definition read: numeric re-create: %v", err)
		}
		var unsupported *CapabilityUnsupportedError
		if !definitionRead && !errors.As(err, &unsupported) {
			t.Errorf("no definition read: numeric re-create = %v, want *CapabilityUnsupportedError", err)
		}
		if host.proposed != 0 || len(host.typeChanges) != 0 || host.defs["a"] != text {
			t.Errorf("definition read %v: proposed %d, type changes %v, index %v; want the text index untouched", definitionRead, host.proposed, host.typeChanges, host.defs["a"])
		}
	}
}

// A definition read or an existence scan that fails, rather than answering or
// not knowing the query, fails the create: nothing is proposed on it.
func TestIndexService_CreateIndex_KeyOrderOff_FailedReadIsReturned(t *testing.T) {
	failed := errors.New("read timed out")
	for name, prepare := range map[string]func(*keyOrderOffHost){
		"definition":      func(h *keyOrderOffHost) { h.definitionErr = failed },
		"incomplete data": func(h *keyOrderOffHost) { h.definitionErr = &statemachine.IncompleteDataError{Reason: "short read"} },
		"existence scan":  func(h *keyOrderOffHost) { h.noDefinitionRead, h.scanErr = true, failed },
	} {
		for _, config := range []IndexConfig{{}, {ValueType: index.IndexValueTypeNumeric}} {
			host := newKeyOrderOffHost(map[string]index.IndexDefinition{})
			prepare(host)
			err := NewIndexService(host, 1).CreateIndex(context.Background(), "a", "f", config)
			var read *ReadError
			if !errors.As(err, &read) {
				t.Errorf("%s, value type %v: CreateIndex = %v, want *ReadError", name, config.ValueType, err)
			}
			if host.proposed != 0 {
				t.Errorf("%s, value type %v: proposed %d creates, want 0", name, config.ValueType, host.proposed)
			}
		}
	}
}

// structuralUnsupportedError is a refusal the engines' InvalidQueryError has the
// shape of.
type structuralUnsupportedError bool

func (structuralUnsupportedError) Error() string                { return "invalid query" }
func (e structuralUnsupportedError) UnsupportedQueryType() bool { return bool(e) }

// Both shapes a state machine refuses an unknown query in are recognised, and
// no other error is.
func TestUnsupportedIndexQuery(t *testing.T) {
	for _, c := range []struct {
		err  error
		want bool
	}{
		{structuralUnsupportedError(true), true},
		{structuralUnsupportedError(false), false},
		{fmt.Errorf("read: %w", &statemachine.IncompleteDataError{Reason: "unsupported query type"}), true},
		{&statemachine.IncompleteDataError{Reason: "short read"}, false},
		{errors.New("unsupported query type"), false},
	} {
		if got := unsupportedIndexQuery(c.err); got != c.want {
			t.Errorf("unsupportedIndexQuery(%v) = %v, want %v", c.err, got, c.want)
		}
	}
}
