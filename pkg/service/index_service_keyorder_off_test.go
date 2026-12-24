// Copyright (c) 2025 Jeremy Hahn
// SPDX-License-Identifier: AGPL-3.0-only

package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
)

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
	// readBarrier, when set, holds each of the first barrierCount reads until
	// all of them are in flight, so creates through several nodes all read
	// the shard before any proposes.
	readBarrier  *sync.WaitGroup
	barrierCount int32
	barrierReads atomic.Int32
	// noDefinitionRead answers index.IndexDefinitionRequest as a state
	// machine that does not know it.
	noDefinitionRead bool
}

func newKeyOrderOffHost(defs map[string]index.IndexDefinition) *keyOrderOffHost {
	h := &keyOrderOffHost{defs: defs}
	h.syncReadFn = func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
		result, err := h.read(query)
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
			return nil, errors.New("invalid query: unsupported query type")
		}
		def, ok := h.defs[q.IndexName]
		if !ok {
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		return def, nil
	case IndexScanRequest:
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
// Without the key-order form only the text create of the missing name is
// proposed; the numeric one waits for the feature.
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
		if errs[0] != nil {
			t.Fatalf("definition read %v: text create: %v, want proposed", definitionRead, errs[0])
		}
		var notActive *feature.NotActiveError
		if !errors.As(errs[1], &notActive) {
			t.Fatalf("definition read %v: numeric create = %v, want *feature.NotActiveError", definitionRead, errs[1])
		}
		if len(host.typeChanges) != 0 || host.proposed != 1 {
			t.Fatalf("definition read %v: proposed %d, type changes %v; want 1 proposal and none", definitionRead, host.proposed, host.typeChanges)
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
