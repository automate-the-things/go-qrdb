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
	"slices"
	"testing"

	quicraft "github.com/jeremyhahn/go-quicraft/pkg"
	"github.com/jeremyhahn/go-quicraft/pkg/sm"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/statemachine"
)

// catalogGatedHost is a FeatureGatedHost that answers index-catalog as
// active and records every create it is proposed.
type catalogGatedHost struct {
	mockHost
	active  bool
	asked   []feature.Feature
	creates []protocol.IndexCreateOptions
}

func newCatalogGatedHost(t *testing.T, active bool) *catalogGatedHost {
	t.Helper()
	h := &catalogGatedHost{active: active}
	// The shard holds no index yet.
	h.syncReadFn = func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
		switch q := query.(type) {
		case IndexDefinitionRequest:
			return nil, &index.NotFoundError{Name: q.IndexName}
		case IndexScanRequest:
			return nil, &index.NotFoundError{Name: q.IndexName}
		}
		t.Fatalf("CreateIndex read %T; want an index definition or scan alone", query)
		return nil, nil
	}
	h.syncProposeFn = func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		_, _, opts, err := protocol.DecodeIndexCreateOpts(cmd[1:])
		if err != nil {
			t.Fatalf("DecodeIndexCreateOpts: %v", err)
		}
		h.creates = append(h.creates, opts)
		return sm.Result{Value: 1}, nil
	}
	return h
}

func (h *catalogGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	h.asked = append(h.asked, f)
	return h.active && f == featuregate.IndexCatalog
}

var _ FeatureGatedHost = (*catalogGatedHost)(nil)

// wantIndexCreateRefused fails t unless err refuses a create until want is
// enabled on shard 1 and nothing was proposed.
func wantIndexCreateRefused(t *testing.T, err error, creates []protocol.IndexCreateOptions, want feature.Feature) {
	t.Helper()
	var inactive *feature.NotActiveError
	if !errors.As(err, &inactive) || inactive.Feature != want || inactive.ShardID != 1 {
		t.Fatalf("CreateIndex = %v, want *feature.NotActiveError for %s on shard 1", err, want)
	}
	if len(creates) != 0 {
		t.Fatalf("proposed creates %+v, want none", creates)
	}
}

// A create writes the replicated index catalog only once every member of
// the group does: on a gated host the create of a new name is refused until
// index-catalog is active, and on a host that gates nothing (a standalone
// node, the only replica) it is proposed with Catalog set at once.
func TestIndexService_CreateIndex_CatalogFollowsTheGate(t *testing.T) {
	for _, active := range []bool{false, true} {
		host := newCatalogGatedHost(t, active)
		err := NewIndexService(host, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{})
		want := featuregate.IndexCatalog
		if active {
			// This host never enables index-key-order.
			want = featuregate.IndexKeyOrder
		}
		wantIndexCreateRefused(t, err, host.creates, want)
		if !slices.Contains(host.asked, featuregate.IndexCatalog) {
			t.Fatalf("gate %v: asked %v, want %s", active, host.asked, featuregate.IndexCatalog)
		}
	}

	var proposed []byte
	host := &mockHost{syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		proposed = cmd
		return sm.Result{Value: 1}, nil
	}}
	if err := NewIndexService(host, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex on an ungated host: %v", err)
	}
	if _, _, opts, err := protocol.DecodeIndexCreateOpts(proposed[1:]); err != nil || !opts.Catalog {
		t.Fatalf("ungated create = %+v (%v), want Catalog set", opts, err)
	}
}

// keyOrderGatedHost is a FeatureGatedHost that answers index-key-order as
// active or not, and every other feature as active.
type keyOrderGatedHost struct {
	*catalogGatedHost
}

func (h keyOrderGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	h.asked = append(h.asked, f)
	return f != featuregate.IndexKeyOrder || h.active
}

// A create builds a text index in value order only once every member of the
// group does: on a gated host the create of a new name is refused until
// index-key-order is active, and is then proposed with KeyOrder and Catalog
// set; on a host that gates nothing (a standalone node, the only replica) it
// is so at once.
func TestIndexService_CreateIndex_KeyOrderFollowsTheGate(t *testing.T) {
	gated := keyOrderGatedHost{newCatalogGatedHost(t, false)}
	svc := NewIndexService(gated, 1)
	err := svc.CreateIndex(context.Background(), "idx", "f", IndexConfig{})
	wantIndexCreateRefused(t, err, gated.creates, featuregate.IndexKeyOrder)

	// The same create, sent again once the feature is enabled, is proposed.
	gated.active = true
	if err := svc.CreateIndex(context.Background(), "idx", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex with the features enabled: %v", err)
	}
	if len(gated.creates) != 1 || !gated.creates[0].KeyOrder || !gated.creates[0].Catalog {
		t.Fatalf("proposed creates %+v, want one with KeyOrder and Catalog", gated.creates)
	}

	var proposed []byte
	host := &mockHost{syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		proposed = cmd
		return sm.Result{Value: 1}, nil
	}}
	if err := NewIndexService(host, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex on an ungated host: %v", err)
	}
	if _, _, opts, err := protocol.DecodeIndexCreateOpts(proposed[1:]); err != nil || !opts.KeyOrder {
		t.Fatalf("ungated create = %+v (%v), want KeyOrder set", opts, err)
	}
}

// Before the features are enabled, a text create naming an index the shard
// already holds as text is answered without a proposal, and one on a shard
// with no index subsystem is proposed, so that the missing subsystem, which no
// feature supplies, is what the caller learns.
func TestIndexService_CreateIndex_BeforeTheFeaturesAnswersKnownNames(t *testing.T) {
	held := newCatalogGatedHost(t, false)
	held.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
		return index.IndexDefinition{}, nil
	}
	if err := NewIndexService(held, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex of a held name: %v", err)
	}
	if len(held.creates) != 0 {
		t.Fatalf("held name: proposed creates %+v, want none", held.creates)
	}

	bare := newCatalogGatedHost(t, false)
	bare.syncReadFn = func(context.Context, uint64, interface{}) (interface{}, error) {
		return nil, &statemachine.ServiceNotConfiguredError{Service: "index"}
	}
	if err := NewIndexService(bare, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex with no index subsystem: %v", err)
	}
	if len(bare.creates) != 1 {
		t.Fatalf("no index subsystem: proposed creates %+v, want one", bare.creates)
	}
}

// uniqueStrictGatedHost is a FeatureGatedHost that answers
// index-unique-strict as active or not, and every other feature as active.
type uniqueStrictGatedHost struct {
	*catalogGatedHost
}

func (h uniqueStrictGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.IndexUniqueStrict || h.active
}

// A create carries the strict unique form only once every member of the
// group applies it alike: on a gated host it is proposed with UniqueStrict
// set exactly when index-unique-strict is active, and always beside the
// revised form; on a host that gates nothing always.
func TestIndexService_CreateIndex_UniqueStrictFollowsTheGate(t *testing.T) {
	for _, active := range []bool{false, true} {
		host := uniqueStrictGatedHost{newCatalogGatedHost(t, active)}
		if err := NewIndexService(host, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{Unique: true}); err != nil {
			t.Fatalf("CreateIndex (gate %v): %v", active, err)
		}
		if len(host.creates) != 1 || host.creates[0].UniqueStrict != active || !host.creates[0].KeyOrderRecord {
			t.Fatalf("gate %v: proposed creates %+v, want one with KeyOrderRecord and UniqueStrict=%v", active, host.creates, active)
		}
	}

	var proposed []byte
	host := &mockHost{syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		proposed = cmd
		return sm.Result{Value: 1}, nil
	}}
	if err := NewIndexService(host, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{Unique: true}); err != nil {
		t.Fatalf("CreateIndex on an ungated host: %v", err)
	}
	if _, _, opts, err := protocol.DecodeIndexCreateOpts(proposed[1:]); err != nil || !opts.UniqueStrict || !opts.KeyOrderRecord {
		t.Fatalf("ungated create = %+v (%v), want KeyOrderRecord and UniqueStrict set", opts, err)
	}
}

// The strict unique form goes with every text create, unique or not: a
// same-owner re-create keeps the existing definition's uniqueness, so one
// asking for none -- the default -- must still let the apply handler check a
// unique index it re-creates. A numeric create never carries UniqueStrict and
// keeps the revised KeyOrderRecord form alone.
func TestIndexService_CreateIndex_UniqueStrictForEveryTextCreate(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg  IndexConfig
		want bool
	}{
		"non-unique text": {cfg: IndexConfig{}, want: true},
		"unique text":     {cfg: IndexConfig{Unique: true}, want: true},
		"numeric unique":  {cfg: IndexConfig{Unique: true, ValueType: index.IndexValueTypeNumeric}, want: false},
		"numeric":         {cfg: IndexConfig{ValueType: index.IndexValueTypeNumeric}, want: false},
	} {
		host := uniqueStrictGatedHost{newCatalogGatedHost(t, true)}
		if err := NewIndexService(host, 1).CreateIndex(context.Background(), "idx", "f", tc.cfg); err != nil {
			t.Fatalf("%s: CreateIndex: %v", name, err)
		}
		if len(host.creates) != 1 || host.creates[0].UniqueStrict != tc.want || !host.creates[0].KeyOrderRecord {
			t.Fatalf("%s: proposed creates %+v, want one with KeyOrderRecord and UniqueStrict=%v", name, host.creates, tc.want)
		}
	}
}

// keyOrderUniqueGatedHost is a FeatureGatedHost that answers
// index-key-order-unique as active or not, and every other feature as
// active.
type keyOrderUniqueGatedHost struct {
	*catalogGatedHost
}

func (h keyOrderUniqueGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	h.asked = append(h.asked, f)
	return f != featuregate.IndexKeyOrderUnique || h.active
}

// A unique revised create over records holding a value twice is refused only
// once every member refuses it alike (go-qrdb#2752): on a gated host the
// create is proposed with KeyOrderUnique set exactly when
// index-key-order-unique is active, always beside KeyOrderRecord, and on a
// host that gates nothing always.
func TestIndexService_CreateIndex_KeyOrderUniqueFollowsTheGate(t *testing.T) {
	for _, active := range []bool{false, true} {
		host := keyOrderUniqueGatedHost{newCatalogGatedHost(t, active)}
		if err := NewIndexService(host, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{Unique: true}); err != nil {
			t.Fatalf("CreateIndex (gate %v): %v", active, err)
		}
		if len(host.creates) != 1 || host.creates[0].KeyOrderUnique != active || !host.creates[0].KeyOrderRecord {
			t.Fatalf("gate %v: proposed creates %+v, want one with KeyOrderRecord and KeyOrderUnique=%v", active, host.creates, active)
		}
	}
	// Without the key-order form the flag is never proposed: nothing is.
	host := keyOrderGatedHost{newCatalogGatedHost(t, false)}
	err := NewIndexService(host, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{Unique: true})
	wantIndexCreateRefused(t, err, host.creates, featuregate.IndexKeyOrder)

	var proposed []byte
	ungated := &mockHost{syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		proposed = cmd
		return sm.Result{Value: 1}, nil
	}}
	if err := NewIndexService(ungated, 1).CreateIndex(context.Background(), "idx", "f", IndexConfig{Unique: true}); err != nil {
		t.Fatalf("CreateIndex on an ungated host: %v", err)
	}
	if _, _, opts, err := protocol.DecodeIndexCreateOpts(proposed[1:]); err != nil || !opts.KeyOrderUnique || !opts.KeyOrderRecord {
		t.Fatalf("ungated create = %+v (%v), want KeyOrderRecord and KeyOrderUnique set", opts, err)
	}
}

// ---------------------------------------------------------------------------
// NewIndexService
// ---------------------------------------------------------------------------

func TestIndexService_NewIndexService_PreservesShardID(t *testing.T) {
	var capturedShardID uint64
	host := &mockHost{
		syncProposeFn: func(_ context.Context, shardID uint64, _ []byte) (sm.Result, error) {
			capturedShardID = shardID
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewIndexService(host, 42)
	err := svc.CreateIndex(context.Background(), "test_idx", "field1", IndexConfig{})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if capturedShardID != 42 {
		t.Fatalf("expected shardID 42, got %d", capturedShardID)
	}
}

// ---------------------------------------------------------------------------
// CreateIndex
// ---------------------------------------------------------------------------

func TestIndexService_CreateIndex(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewIndexService(host, 1)
	err := svc.CreateIndex(context.Background(), "my_idx", "field1", IndexConfig{
		Unique: true,
		Sparse: false,
	})
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}

func TestIndexService_CreateIndex_EncodesCommand(t *testing.T) {
	var capturedCmd []byte
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			capturedCmd = make([]byte, len(cmd))
			copy(capturedCmd, cmd)
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewIndexService(host, 1)
	err := svc.CreateIndex(context.Background(), "idx_enc", "field_enc", IndexConfig{
		Unique: true,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(capturedCmd) == 0 {
		t.Fatal("expected non-empty command to be proposed")
	}
	// First byte should be the OpIndexCreate op code (50).
	if capturedCmd[0] != 50 {
		t.Fatalf("expected op code 50, got %d", capturedCmd[0])
	}
}

// ---------------------------------------------------------------------------
// CreateIndex: NotLeader
// ---------------------------------------------------------------------------

func TestIndexService_CreateIndex_NotLeader(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       5,
				LeaderID:      3,
				LeaderAddress: "10.0.0.3:9100",
			}
		},
	}

	svc := NewIndexService(host, 5)
	err := svc.CreateIndex(context.Background(), "idx", "field", IndexConfig{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 5 {
		t.Fatalf("expected ShardID 5, got %d", nle.ShardID)
	}
	if nle.LeaderID != 3 {
		t.Fatalf("expected LeaderID 3, got %d", nle.LeaderID)
	}
	if nle.LeaderAddress != "10.0.0.3:9100" {
		t.Fatalf("expected LeaderAddress 10.0.0.3:9100, got %s", nle.LeaderAddress)
	}
}

func TestIndexService_CreateIndex_ProposeError(t *testing.T) {
	sentinel := errors.New("raft timeout")
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewIndexService(host, 1)
	err := svc.CreateIndex(context.Background(), "idx", "field", IndexConfig{})
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
	if !errors.Is(pe.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", pe.Unwrap())
	}
}

// ---------------------------------------------------------------------------
// DropIndex
// ---------------------------------------------------------------------------

func TestIndexService_DropIndex(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewIndexService(host, 1)
	err := svc.DropIndex(context.Background(), "my_idx")
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
}

func TestIndexService_DropIndex_EncodesCommand(t *testing.T) {
	var capturedCmd []byte
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
			capturedCmd = make([]byte, len(cmd))
			copy(capturedCmd, cmd)
			return sm.Result{Value: 1}, nil
		},
	}

	svc := NewIndexService(host, 1)
	err := svc.DropIndex(context.Background(), "drop_idx")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(capturedCmd) == 0 {
		t.Fatal("expected non-empty command")
	}
	// First byte should be OpIndexDrop (51).
	if capturedCmd[0] != 51 {
		t.Fatalf("expected op code 51, got %d", capturedCmd[0])
	}
}

// ---------------------------------------------------------------------------
// DropIndex: ProposeError
// ---------------------------------------------------------------------------

func TestIndexService_DropIndex_ProposeError(t *testing.T) {
	sentinel := errors.New("proposal dropped")
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, sentinel
		},
	}

	svc := NewIndexService(host, 1)
	err := svc.DropIndex(context.Background(), "idx")
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
	if !errors.Is(pe.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", pe.Unwrap())
	}
}

func TestIndexService_DropIndex_NotLeader(t *testing.T) {
	host := &mockHost{
		syncProposeFn: func(_ context.Context, _ uint64, _ []byte) (sm.Result, error) {
			return sm.Result{}, &quicraft.NotLeaderError{
				ShardID:       7,
				LeaderID:      2,
				LeaderAddress: "10.0.0.2:9100",
			}
		},
	}

	svc := NewIndexService(host, 7)
	err := svc.DropIndex(context.Background(), "idx")
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 7 {
		t.Fatalf("expected ShardID 7, got %d", nle.ShardID)
	}
}

// ---------------------------------------------------------------------------
// Query
// ---------------------------------------------------------------------------

func TestIndexService_Query(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			q, ok := query.(IndexQueryRequest)
			if !ok {
				t.Fatalf("expected IndexQueryRequest, got %T", query)
			}
			if q.IndexName != "my_idx" {
				t.Fatalf("expected index name my_idx, got %s", q.IndexName)
			}
			if string(q.Value) != "alice" {
				t.Fatalf("expected value alice, got %s", string(q.Value))
			}
			return [][]byte{[]byte("100"), []byte("200"), []byte("300")}, nil
		},
	}

	svc := NewIndexService(host, 1)
	ids, err := svc.Query(context.Background(), "my_idx", []byte("alice"))
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(ids) != 3 {
		t.Fatalf("expected 3 IDs, got %d", len(ids))
	}
	if string(ids[0]) != "100" || string(ids[1]) != "200" || string(ids[2]) != "300" {
		t.Fatalf("unexpected keys: %v", ids)
	}
}

func TestIndexService_Query_EmptyResult(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return [][]byte{}, nil
		},
	}

	svc := NewIndexService(host, 1)
	ids, err := svc.Query(context.Background(), "idx", []byte("nobody"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ids) != 0 {
		t.Fatalf("expected 0 IDs, got %d", len(ids))
	}
}

// ---------------------------------------------------------------------------
// Query: NotFound / ReadError
// ---------------------------------------------------------------------------

func TestIndexService_Query_NotFound(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{
				ShardID:       3,
				LeaderID:      5,
				LeaderAddress: "10.0.0.5:9100",
			}
		},
	}

	svc := NewIndexService(host, 3)
	_, err := svc.Query(context.Background(), "idx", []byte("val"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 3 {
		t.Fatalf("expected ShardID 3, got %d", nle.ShardID)
	}
}

func TestIndexService_Query_ReadError(t *testing.T) {
	sentinel := errors.New("state machine error")
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, sentinel
		},
	}

	svc := NewIndexService(host, 1)
	_, err := svc.Query(context.Background(), "idx", []byte("val"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
	if !errors.Is(re.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", re.Unwrap())
	}
}

// ---------------------------------------------------------------------------
// Scan
// ---------------------------------------------------------------------------

func TestIndexService_Scan(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, query interface{}) (interface{}, error) {
			q, ok := query.(IndexScanRequest)
			if !ok {
				t.Fatalf("expected IndexScanRequest, got %T", query)
			}
			if q.IndexName != "scan_idx" {
				t.Fatalf("expected index name scan_idx, got %s", q.IndexName)
			}
			if string(q.Start) != "a" {
				t.Fatalf("expected start 'a', got %s", string(q.Start))
			}
			if string(q.End) != "z" {
				t.Fatalf("expected end 'z', got %s", string(q.End))
			}
			return map[string][][]byte{
				"apple":  {[]byte("1"), []byte("2")},
				"banana": {[]byte("3")},
			}, nil
		},
	}

	svc := NewIndexService(host, 1)
	result, err := svc.Scan(context.Background(), "scan_idx", []byte("a"), []byte("z"))
	if err != nil {
		t.Fatalf("expected nil error, got %v", err)
	}
	if len(result) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(result))
	}
	if len(result["apple"]) != 2 {
		t.Fatalf("expected 2 IDs for apple, got %d", len(result["apple"]))
	}
	if len(result["banana"]) != 1 {
		t.Fatalf("expected 1 ID for banana, got %d", len(result["banana"]))
	}
}

func TestIndexService_Scan_EmptyResult(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return map[string][][]byte{}, nil
		},
	}

	svc := NewIndexService(host, 1)
	result, err := svc.Scan(context.Background(), "idx", []byte("a"), []byte("b"))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(result) != 0 {
		t.Fatalf("expected 0 entries, got %d", len(result))
	}
}

// ---------------------------------------------------------------------------
// Scan: ReadError
// ---------------------------------------------------------------------------

func TestIndexService_Scan_ReadError(t *testing.T) {
	sentinel := errors.New("scan failed")
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, sentinel
		},
	}

	svc := NewIndexService(host, 1)
	_, err := svc.Scan(context.Background(), "idx", []byte("a"), []byte("z"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
	if !errors.Is(re.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", re.Unwrap())
	}
}

// TestIndexService_MissingIndex_IsIndexNotFound pins that a query or scan
// naming an index the state machine does not have surfaces as
// *IndexNotFoundError -- which every transport classifies NotFound -- and not
// as *ReadError, which every transport reports as an internal fault.
func TestIndexService_MissingIndex_IsIndexNotFound(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &index.NotFoundError{Name: "idx_gone"}
		},
	}
	svc := NewIndexService(host, 1)

	calls := map[string]func() error{
		"query": func() error {
			_, err := svc.Query(context.Background(), "idx_gone", []byte("v"))
			return err
		},
		"scan": func() error {
			_, err := svc.Scan(context.Background(), "idx_gone", []byte("a"), []byte("z"))
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			err := call()
			var inf *IndexNotFoundError
			if !errors.As(err, &inf) {
				t.Fatalf("expected *IndexNotFoundError, got %T: %v", err, err)
			}
			if inf.Name != "idx_gone" {
				t.Fatalf("Name = %q, want %q", inf.Name, "idx_gone")
			}
			var re *ReadError
			if errors.As(err, &re) {
				t.Fatalf("a missing index must not be a *ReadError: %v", err)
			}
		})
	}
}

// TestIndexService_Page_LimitRefusedBeforeRead pins that a limit outside
// 1..MaxPageLimit is refused by type and costs no read.
func TestIndexService_Page_LimitRefusedBeforeRead(t *testing.T) {
	reads := 0
	host := &mockHost{
		syncReadFn: func(context.Context, uint64, interface{}) (interface{}, error) {
			reads++
			return &index.Page{}, nil
		},
	}
	svc := NewIndexService(host, 1)
	for _, limit := range []int{-1, 0, index.MaxPageLimit + 1} {
		_, err := svc.Page(context.Background(), index.IndexPageRequest{IndexName: "idx", Limit: limit})
		var le *index.PageLimitError
		if !errors.As(err, &le) || le.Limit != limit || le.Max != index.MaxPageLimit {
			t.Errorf("limit %d: err = %v (%T), want *index.PageLimitError", limit, err, err)
		}
	}
	if reads != 0 {
		t.Fatalf("a refused limit read the host %d times", reads)
	}
	for _, limit := range []int{1, index.MaxPageLimit} {
		if _, err := svc.Page(context.Background(), index.IndexPageRequest{IndexName: "idx", Limit: limit}); err != nil {
			t.Errorf("limit %d: %v", limit, err)
		}
	}
	if reads != 2 {
		t.Fatalf("two accepted limits read the host %d times, want 2", reads)
	}
}

// TestIndexService_Page_ErrorsKeepTheirType pins that a caller finds each
// page refusal, and a missing index, by type through the service.
func TestIndexService_Page_ErrorsKeepTheirType(t *testing.T) {
	page := func(result interface{}, readErr error) error {
		svc := NewIndexService(&mockHost{
			syncReadFn: func(context.Context, uint64, interface{}) (interface{}, error) { return result, readErr },
		}, 1)
		_, err := svc.Page(context.Background(), index.IndexPageRequest{IndexName: "idx", Limit: 1})
		return err
	}

	var le *index.PageLimitError
	if err := page(nil, &index.PageLimitError{Limit: 1, Max: 0}); !errors.As(err, &le) {
		t.Errorf("limit: got %T: %v", err, err)
	}
	var pos *index.InvalidPagePositionError
	if err := page(nil, &index.InvalidPagePositionError{IndexName: "idx"}); !errors.As(err, &pos) || pos.IndexName != "idx" {
		t.Errorf("position: got %T: %v", err, err)
	}
	var uns *index.PageUnsupportedError
	if err := page(nil, &index.PageUnsupportedError{IndexName: "idx", Reason: "why"}); !errors.As(err, &uns) || uns.Reason != "why" {
		t.Errorf("unsupported: got %T: %v", err, err)
	}
	var inf *IndexNotFoundError
	if err := page(nil, &index.NotFoundError{Name: "idx"}); !errors.As(err, &inf) || inf.Name != "idx" {
		t.Errorf("missing index: got %T: %v", err, err)
	}
	var urt *unexpectedResultTypeError
	for _, result := range []interface{}{nil, "page", (*index.Page)(nil)} {
		if err := page(result, nil); !errors.As(err, &urt) {
			t.Errorf("result %T: got %T: %v", result, err, err)
		}
	}
}

func TestIndexService_Scan_NotLeader(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return nil, &quicraft.NotLeaderError{
				ShardID:       9,
				LeaderID:      4,
				LeaderAddress: "10.0.0.4:9100",
			}
		},
	}

	svc := NewIndexService(host, 9)
	_, err := svc.Scan(context.Background(), "idx", []byte("a"), []byte("z"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 9 {
		t.Fatalf("expected ShardID 9, got %d", nle.ShardID)
	}
}

// ---------------------------------------------------------------------------
// translateProposeError
// ---------------------------------------------------------------------------

func TestIndexService_translateProposeError_NotLeader(t *testing.T) {
	err := translateProposeError(&quicraft.NotLeaderError{
		ShardID:       10,
		LeaderID:      2,
		LeaderAddress: "192.168.0.2:9100",
	})

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 10 {
		t.Fatalf("expected ShardID 10, got %d", nle.ShardID)
	}
}

func TestIndexService_translateProposeError_GenericError(t *testing.T) {
	sentinel := errors.New("generic failure")

	err := translateProposeError(sentinel)

	var pe *ProposeError
	if !errors.As(err, &pe) {
		t.Fatalf("expected *ProposeError, got %T: %v", err, err)
	}
	if !errors.Is(pe.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", pe.Unwrap())
	}
}

// ---------------------------------------------------------------------------
// translateReadError
// ---------------------------------------------------------------------------

func TestIndexService_translateReadError_NotLeader(t *testing.T) {
	svc := &IndexService{host: &mockHost{}, shardID: 1}

	err := svc.translateReadError(&quicraft.NotLeaderError{
		ShardID:       12,
		LeaderID:      6,
		LeaderAddress: "192.168.0.6:9100",
	})

	var nle *NotLeaderError
	if !errors.As(err, &nle) {
		t.Fatalf("expected *NotLeaderError, got %T: %v", err, err)
	}
	if nle.ShardID != 12 {
		t.Fatalf("expected ShardID 12, got %d", nle.ShardID)
	}
}

func TestIndexService_translateReadError_GenericError(t *testing.T) {
	svc := &IndexService{host: &mockHost{}, shardID: 1}
	sentinel := errors.New("read failure")

	err := svc.translateReadError(sentinel)

	var re *ReadError
	if !errors.As(err, &re) {
		t.Fatalf("expected *ReadError, got %T: %v", err, err)
	}
	if !errors.Is(re.Unwrap(), sentinel) {
		t.Fatalf("expected underlying sentinel, got %v", re.Unwrap())
	}
}

// ---------------------------------------------------------------------------
// Query: UnexpectedResultType
// ---------------------------------------------------------------------------

func TestIndexService_Query_UnexpectedResultType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "not-a-slice", nil
		},
	}

	svc := NewIndexService(host, 1)
	_, err := svc.Query(context.Background(), "idx", []byte("val"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var urte *unexpectedResultTypeError
	if !errors.As(err, &urte) {
		t.Fatalf("expected *unexpectedResultTypeError, got %T: %v", err, err)
	}
}

func TestIndexService_Scan_UnexpectedResultType(t *testing.T) {
	host := &mockHost{
		syncReadFn: func(_ context.Context, _ uint64, _ interface{}) (interface{}, error) {
			return "not-a-map", nil
		},
	}

	svc := NewIndexService(host, 1)
	_, err := svc.Scan(context.Background(), "idx", []byte("a"), []byte("z"))
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var urte *unexpectedResultTypeError
	if !errors.As(err, &urte) {
		t.Fatalf("expected *unexpectedResultTypeError, got %T: %v", err, err)
	}
}

// nameRangesGatedHost is a FeatureGatedHost that answers index-name-ranges
// as active or not, and every other feature as active.
type nameRangesGatedHost struct {
	*catalogGatedHost
}

func (h nameRangesGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.IndexNameRanges || h.active
}

// A create beside an index whose key range it shares is refused only once
// every member refuses it alike (go-qrdb#2753): on a gated host the create
// is proposed with NameRanges set exactly when index-name-ranges is active,
// and on a host that gates nothing always.
func TestIndexService_CreateIndex_NameRangesFollowsTheGate(t *testing.T) {
	for _, active := range []bool{false, true} {
		host := nameRangesGatedHost{newCatalogGatedHost(t, active)}
		if err := NewIndexService(host, 1).CreateIndex(context.Background(), "a:b", "f", IndexConfig{}); err != nil {
			t.Fatalf("CreateIndex (gate %v): %v", active, err)
		}
		if len(host.creates) != 1 || host.creates[0].NameRanges != active {
			t.Fatalf("gate %v: proposed creates %+v, want one with NameRanges=%v", active, host.creates, active)
		}
	}

	var proposed []byte
	ungated := &mockHost{syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		proposed = cmd
		return sm.Result{Value: 1}, nil
	}}
	if err := NewIndexService(ungated, 1).CreateIndex(context.Background(), "a:b", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex on an ungated host: %v", err)
	}
	if _, _, opts, err := protocol.DecodeIndexCreateOpts(proposed[1:]); err != nil || !opts.NameRanges {
		t.Fatalf("ungated create = %+v (%v), want NameRanges set", opts, err)
	}
}

// nameRangesRebuildGatedHost is a FeatureGatedHost that answers
// index-name-ranges-rebuild as active or not, and every other feature as
// active.
type nameRangesRebuildGatedHost struct {
	*catalogGatedHost
}

func (h nameRangesRebuildGatedHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return f != featuregate.IndexNameRangesRebuild || h.active
}

// A release that has index-name-ranges alone rebuilds an index sharing its
// range (go-qrdb#2825), so on a gated host the create carries
// NameRangesRebuild exactly when index-name-ranges-rebuild is active, and
// NameRanges whether it is or not; on a host that gates nothing always both.
func TestIndexService_CreateIndex_NameRangesRebuildFollowsTheGate(t *testing.T) {
	for _, active := range []bool{false, true} {
		host := nameRangesRebuildGatedHost{newCatalogGatedHost(t, active)}
		if err := NewIndexService(host, 1).CreateIndex(context.Background(), "a:b", "f", IndexConfig{}); err != nil {
			t.Fatalf("CreateIndex (gate %v): %v", active, err)
		}
		if len(host.creates) != 1 || host.creates[0].NameRangesRebuild != active || !host.creates[0].NameRanges {
			t.Fatalf("gate %v: proposed creates %+v, want one with NameRanges and NameRangesRebuild=%v", active, host.creates, active)
		}
	}

	var proposed []byte
	ungated := &mockHost{syncProposeFn: func(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
		proposed = cmd
		return sm.Result{Value: 1}, nil
	}}
	if err := NewIndexService(ungated, 1).CreateIndex(context.Background(), "a:b", "f", IndexConfig{}); err != nil {
		t.Fatalf("CreateIndex on an ungated host: %v", err)
	}
	if _, _, opts, err := protocol.DecodeIndexCreateOpts(proposed[1:]); err != nil || !opts.NameRangesRebuild || !opts.NameRanges {
		t.Fatalf("ungated create = %+v (%v), want NameRanges and NameRangesRebuild set", opts, err)
	}
}
