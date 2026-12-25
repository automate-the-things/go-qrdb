//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package store

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"

	"github.com/jeremyhahn/go-quicraft/pkg/sm"
	"github.com/jeremyhahn/go-quicraft/pkg/sm/kv"

	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// proposalHost is a group as the index service sees it: reads answer from
// state, a feature is enabled when active names it, and a proposal is kept
// rather than applied, so a test can apply it in the Update it chooses.
type proposalHost struct {
	service.Host // the methods CreateIndex never calls

	state    *PebbleStateMachine
	active   []feature.Feature
	proposed [][]byte
}

func (h *proposalHost) FeatureEnabled(_ uint64, f feature.Feature) bool {
	return slices.Contains(h.active, f)
}

func (h *proposalHost) SyncRead(ctx context.Context, _ uint64, query interface{}) (interface{}, error) {
	return h.state.Lookup(ctx, query)
}

func (h *proposalHost) SyncPropose(_ context.Context, _ uint64, cmd []byte) (sm.Result, error) {
	h.proposed = append(h.proposed, cmd)
	return sm.Result{Value: 1}, nil
}

// proposeCreate returns the command the index service proposes for a create
// over s with the features in active enabled, or the service's refusal.
func proposeCreate(t *testing.T, s *PebbleStateMachine, active []feature.Feature, cfg service.IndexConfig) ([]byte, error) {
	t.Helper()
	h := &proposalHost{state: s, active: active}
	err := service.NewIndexService(h, 1).CreateIndex(context.Background(), "by_v", "v", cfg)
	if err != nil {
		if len(h.proposed) != 0 {
			t.Fatalf("CreateIndex refused with %v after proposing %d commands; want none proposed", err, len(h.proposed))
		}
		return nil, err
	}
	if len(h.proposed) != 1 {
		t.Fatalf("CreateIndex proposed %d commands; want 1", len(h.proposed))
	}
	return h.proposed[0], nil
}

// wantSameByV fails unless both replicas define by_v alike and answer the
// same entries for it.
func wantSameByV(t *testing.T, grouped, separate *PebbleStateMachine) {
	t.Helper()
	if g, w := string(grouped.indexScopes["by_v"]), string(separate.indexScopes["by_v"]); g != w {
		t.Errorf("by_v scope in one Update = %q, in separate Updates %q; want the same", g, w)
	}
	if g, w := grouped.indexValueTypes["by_v"], separate.indexValueTypes["by_v"]; g != w {
		t.Errorf("by_v value type in one Update = %v, in separate Updates %v; want the same", g, w)
	}
	if g, w := byVEntries(t, grouped), byVEntries(t, separate); !reflect.DeepEqual(g, w) {
		t.Errorf("by_v in one Update = %q, in separate Updates %q; want the same", g, w)
	}
}

func byVEntries(t *testing.T, s *PebbleStateMachine) []string {
	t.Helper()
	keys, err := s.indexes["by_v"].GetAll()
	if err != nil {
		t.Fatalf("by_v GetAll: %v", err)
	}
	out := make([]string, len(keys))
	for i, k := range keys {
		out[i] = string(k)
	}
	slices.Sort(out)
	return out
}

// proposedReplicas returns two replicas holding the same records and the
// same index by_v, created by the command create.
func proposedReplicas(t *testing.T, create []byte, records ...string) (grouped, separate *PebbleStateMachine) {
	t.Helper()
	cmds := [][]byte{create}
	for i := 0; i+1 < len(records); i += 2 {
		cmds = append(cmds, putCmd(records[i], records[i+1]))
	}
	open := func() *PebbleStateMachine {
		s, _ := openIndexedSealable(t)
		if _, err := applyAll(t, s, 2, cmds...); err != nil {
			t.Fatalf("setup Update: %v", err)
		}
		return s
	}
	return open(), open()
}

// applyBothWays applies write and create in one Update on grouped and in two
// on separate, and returns what each answered the create.
func applyBothWays(t *testing.T, grouped, separate *PebbleStateMachine, write, create []byte) (inOne, apart sm.Result) {
	t.Helper()
	res, err := applyAll(t, grouped, 20, write, create)
	if err != nil {
		t.Fatalf("Update of both: %v", err)
	}
	inOne = res[1]
	if _, err := applyAll(t, separate, 20, write); err != nil {
		t.Fatalf("Update of the write: %v", err)
	}
	if res, err = applyAll(t, separate, 21, create); err != nil {
		t.Fatalf("Update of the create: %v", err)
	}
	return inOne, res[0]
}

// allIndexFeatures are the gates that decide the form a create is proposed
// in.
var allIndexFeatures = []feature.Feature{
	featuregate.IndexRescope, featuregate.IndexCatalog, featuregate.IndexKeyOrder,
	featuregate.IndexKeyOrderRecord, featuregate.IndexKeyOrderUnique,
	featuregate.IndexUniqueStrict, featuregate.IndexNameRanges,
}

func featuresWithout(out ...feature.Feature) []feature.Feature {
	return slices.DeleteFunc(slices.Clone(allIndexFeatures), func(f feature.Feature) bool { return slices.Contains(out, f) })
}

// TestIndexCreate_TypeAndScopeChangeNeedsTheKeyOrderForm checks a re-create
// changing the value type, with or without its key scope, is refused before
// anything is proposed while the group cannot take the key-order form: the
// form without it rebuilds from committed storage, so a delete earlier in
// the same Update would leave its record in the index on that replica alone.
// Once the form is available the re-create is proposed, and leaves the same
// index however the log is grouped into Updates.
func TestIndexCreate_TypeAndScopeChangeNeedsTheKeyOrderForm(t *testing.T) {
	text := service.IndexConfig{CaseSensitive: true, KeyPrefix: "member/"}
	numeric := service.IndexConfig{CaseSensitive: true, KeyPrefix: "member/", ValueType: index.IndexValueTypeNumeric}
	for _, d := range []struct {
		name   string
		had    protocol.IndexCreateOptions
		change service.IndexConfig
	}{
		{"text to numeric at another scope", protocol.IndexCreateOptions{KeyPrefix: "other/"}, numeric},
		{"numeric to text at another scope", protocol.IndexCreateOptions{KeyPrefix: "other/", Numeric: true}, text},
		{"text to numeric at the same scope", protocol.IndexCreateOptions{KeyPrefix: "member/"}, numeric},
	} {
		for _, g := range []struct {
			name    string
			active  []feature.Feature
			missing feature.Feature
		}{
			{"no feature", nil, featuregate.IndexCatalog},
			{"no key order", featuresWithout(featuregate.IndexKeyOrder), featuregate.IndexKeyOrder},
			{"no catalog", featuresWithout(featuregate.IndexCatalog), featuregate.IndexCatalog},
			{"no record form", featuresWithout(featuregate.IndexKeyOrderRecord), ""},
			{"every feature", allIndexFeatures, ""},
		} {
			t.Run(d.name+", "+g.name, func(t *testing.T) {
				grouped, separate := proposedReplicas(t, createCmd("by_v", "v", d.had),
					"member/1", `{"v":"1"}`, "member/2", `{"v":"2"}`)
				cmd, err := proposeCreate(t, grouped, g.active, d.change)
				if g.missing != "" {
					var inactive *feature.NotActiveError
					if !errors.As(err, &inactive) || inactive.Feature != g.missing {
						t.Errorf("CreateIndex = %v; want *feature.NotActiveError naming %s", err, g.missing)
					}
				} else if err != nil {
					t.Fatalf("CreateIndex: %v", err)
				}
				if err != nil {
					return
				}
				inOne, apart := applyBothWays(t, grouped, separate, mustEncode(kv.EncodeDelete([]byte("member/2"))), cmd)
				if !reflect.DeepEqual(inOne, apart) {
					t.Errorf("create in one Update = %+v, in separate Updates %+v; want the same", inOne, apart)
				}
				wantSameByV(t, grouped, separate)
				if got := byVEntries(t, grouped); !slices.Equal(got, []string{"member/1"}) {
					t.Errorf("by_v after the delete and the re-create = %q; want [member/1]", got)
				}
			})
		}
	}
}

// TestIndexCreate_KeptValueTypeIsProposedWithoutKeyOrder checks what a
// create proposes before the key-order form is available, read from the
// Pebble state machine's index definition: a text create of a new name is
// proposed; a re-create at the type the index holds is answered without a
// proposal, as the apply path keeps such an index as it is; and a numeric
// create of a new name waits for the feature, so no two outstanding creates
// of one name can change its value type whichever commits first.
func TestIndexCreate_KeptValueTypeIsProposedWithoutKeyOrder(t *testing.T) {
	for _, had := range []bool{false, true} {
		for _, numeric := range []bool{false, true} {
			s, _ := openIndexedSealable(t)
			if had {
				if _, err := applyAll(t, s, 2, createCmd("by_v", "v", protocol.IndexCreateOptions{Numeric: numeric}), putCmd("member/1", `{"v":"7"}`)); err != nil {
					t.Fatalf("setup Update: %v", err)
				}
			}
			cfg := service.IndexConfig{CaseSensitive: true}
			if numeric {
				cfg.ValueType = index.IndexValueTypeNumeric
			}
			h := &proposalHost{state: s}
			err := service.NewIndexService(h, 1).CreateIndex(context.Background(), "by_v", "v", cfg)
			wantProposed := 0
			switch {
			case had:
				if err != nil {
					t.Errorf("index exists, numeric %v: re-create = %v; want it answered", numeric, err)
				}
			case numeric:
				var inactive *feature.NotActiveError
				if !errors.As(err, &inactive) {
					t.Errorf("new numeric create = %v; want *feature.NotActiveError", err)
				}
			default:
				wantProposed = 1
				if err != nil {
					t.Errorf("new text create = %v; want it proposed", err)
				}
			}
			if len(h.proposed) != wantProposed {
				t.Errorf("index exists %v, numeric %v: proposed %d commands; want %d", had, numeric, len(h.proposed), wantProposed)
			}
		}
	}
}

// TestIndexCreate_OwnershipRefusedBeforeValueTypeWithoutKeyOrder checks a
// create naming an index another owner holds as the other value type is
// refused for its owner, as the apply path refuses it, not for the feature.
func TestIndexCreate_OwnershipRefusedBeforeValueTypeWithoutKeyOrder(t *testing.T) {
	s, _ := openIndexedSealable(t)
	if _, err := applyAll(t, s, 2, createCmd("by_v", "v", protocol.IndexCreateOptions{Owner: "collection:x"})); err != nil {
		t.Fatalf("setup Update: %v", err)
	}
	h := &proposalHost{state: s}
	err := service.NewIndexService(h, 1).CreateIndex(context.Background(), "by_v", "v",
		service.IndexConfig{ValueType: index.IndexValueTypeNumeric, Owner: "collection:y"})
	var owned *index.OwnershipError
	if !errors.As(err, &owned) || owned.Owner != "collection:x" {
		t.Fatalf("CreateIndex = %v; want *index.OwnershipError naming collection:x", err)
	}
	if len(h.proposed) != 0 {
		t.Fatalf("proposed %d commands; want none", len(h.proposed))
	}
}

// TestPebbleStateMachine_ReplayedTypeAndScopeChangeKeepsItsRules checks a
// type and scope change already in the log without KeyOrder is applied as
// before, whatever is proposed now: at the requested scope, from committed
// storage, so the record a delete earlier in the same Update removes is
// still indexed.
func TestPebbleStateMachine_ReplayedTypeAndScopeChangeKeepsItsRules(t *testing.T) {
	s, _ := proposedReplicas(t, createCmd("by_v", "v", protocol.IndexCreateOptions{KeyPrefix: "other/"}),
		"member/1", `{"v":"1"}`, "member/2", `{"v":"2"}`)
	res, err := applyAll(t, s, 20, mustEncode(kv.EncodeDelete([]byte("member/2"))),
		createCmd("by_v", "v", protocol.IndexCreateOptions{KeyPrefix: "member/", Numeric: true}))
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if res[1].Value != 1 || len(res[1].Data) != 0 {
		t.Fatalf("replayed create = %+v; want success", res[1])
	}
	if got := string(s.indexScopes["by_v"]); got != "member/" {
		t.Errorf("replayed create scope = %q; want member/", got)
	}
	if got := byVEntries(t, s); !slices.Equal(got, []string{"member/1", "member/2"}) {
		t.Errorf("replayed create indexes %q; want both committed records", got)
	}
}

// TestIndexCreate_UniqueRescopeChecksWhatItIndexes checks a unique re-create
// at another key scope answers the same and installs the same scope whether
// a put that makes a value occur twice shares its Update or comes in one
// before. A form whose duplicate check reads committed storage is proposed
// without the rescope flag and keeps the existing index.
func TestIndexCreate_UniqueRescopeChecksWhatItIndexes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		active   []feature.Feature
		numeric  bool
		write    []byte
		wantFrom string
	}{
		{"text, no record form, duplicate put", featuresWithout(featuregate.IndexKeyOrderRecord), false, putCmd("member/2", `{"v":"1"}`), "other/"},
		{"text, no record form, other put", featuresWithout(featuregate.IndexKeyOrderRecord), false, putCmd("member/2", `{"v":"2"}`), "other/"},
		{"numeric, every feature, duplicate put", allIndexFeatures, true, putCmd("member/2", `{"v":"1"}`), "other/"},
		{"text, every feature, duplicate put", allIndexFeatures, false, putCmd("member/2", `{"v":"1"}`), "other/"},
		{"text, record form alone, duplicate put", featuresWithout(featuregate.IndexKeyOrderUnique, featuregate.IndexUniqueStrict), false, putCmd("member/2", `{"v":"1"}`), "other/"},
		{"text, every feature, other put", allIndexFeatures, false, putCmd("member/2", `{"v":"2"}`), "member/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := service.IndexConfig{CaseSensitive: true, Unique: true, KeyPrefix: "other/"}
			if tc.numeric {
				cfg.ValueType = index.IndexValueTypeNumeric
			}
			empty, _ := openIndexedSealable(t)
			had, err := proposeCreate(t, empty, tc.active, cfg)
			if err != nil {
				t.Fatalf("CreateIndex: %v", err)
			}
			grouped, separate := proposedReplicas(t, had, "member/1", `{"v":"1"}`)
			cfg.KeyPrefix = "member/"
			cmd, err := proposeCreate(t, grouped, tc.active, cfg)
			if err != nil {
				t.Fatalf("CreateIndex at another scope: %v", err)
			}
			inOne, apart := applyBothWays(t, grouped, separate, tc.write, cmd)
			if !reflect.DeepEqual(inOne, apart) {
				t.Errorf("rescope in one Update = %+v, in separate Updates %+v; want the same", inOne, apart)
			}
			wantSameByV(t, grouped, separate)
			if got := string(grouped.indexScopes["by_v"]); got != tc.wantFrom {
				t.Errorf("scope after the rescope = %q; want %q", got, tc.wantFrom)
			}
		})
	}
}
