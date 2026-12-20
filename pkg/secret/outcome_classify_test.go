// Copyright 2026 Jeremy Hahn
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

package secret_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secret"
)

// wrapperScheme is claimed by wrapperResolver, whose errors wrap the walker's
// own error types around resolver detail.
const wrapperScheme = "wrapper://"

// wrapperDetail is the resolver detail wrapperResolver puts in each error.
const wrapperDetail = "wrapped-resolver-detail-7c2e"

type wrapperResolver struct{}

func (wrapperResolver) Scheme() string { return "wrapper" }

func (wrapperResolver) CanResolve(raw string) bool { return strings.HasPrefix(raw, wrapperScheme) }

func (wrapperResolver) Resolve(_ context.Context, raw string) (*secret.SecretValue, error) {
	switch strings.TrimPrefix(raw, wrapperScheme) {
	case "unresolvable":
		return nil, fmt.Errorf("lookup %s: %w", wrapperDetail, &secret.UnresolvableTargetError{Path: wrapperDetail})
	case "unwritable":
		return nil, &secret.UnwritableTargetError{Path: wrapperDetail}
	case "read":
		return nil, &secret.ResolvedReadError{Path: wrapperDetail, Err: errors.New("open " + wrapperDetail)}
	default:
		return nil, &secret.SecretNotFoundError{Scheme: "other-" + wrapperDetail, Name: wrapperDetail}
	}
}

// TestProcess_Outcomes_ResolverErrorsKeepResolverAttribution pins #2670: a
// resolver whose error is, or wraps, one of the walker's own error types with
// its own text still yields a *ResolutionFailedError naming the registry's
// scheme, as every resolver failure does, never the walker type it returned;
// its cause is the withheld category, with none of the resolver's text. A
// missing secret's category names the registry's scheme, not the one in the
// resolver's error.
func TestProcess_Outcomes_ResolverErrorsKeepResolverAttribution(t *testing.T) {
	type config struct {
		Unresolvable *secret.SecretValue
		Unwritable   string
		Read         *secret.SecretValue
		Missing      string
	}
	reg := secret.NewResolverRegistry()
	reg.Register(wrapperResolver{})
	cfg := &config{
		Unresolvable: &secret.SecretValue{Raw: wrapperScheme + "unresolvable"},
		Unwritable:   wrapperScheme + "unwritable",
		Read:         &secret.SecretValue{Raw: wrapperScheme + "read"},
		Missing:      wrapperScheme + "missing",
	}

	result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("err = %v, want ErrUnresolvedSecretURI", err)
	}
	if len(result.Outcomes) != 4 {
		t.Fatalf("Outcomes = %+v, want 4", result.Outcomes)
	}
	for i, o := range result.Outcomes[:3] {
		var rfe *secret.ResolutionFailedError
		if o.State != secret.ReferenceFailed || !errors.As(o.Err, &rfe) || rfe.Scheme != "wrapper" || rfe.Raw != "" {
			t.Errorf("Outcomes[%d] (%s) = %#v, want a wrapper *ResolutionFailedError without reference", i, o.Path, o.Err)
			continue
		}
		var unresolvable *secret.UnresolvableTargetError
		var unwritable *secret.UnwritableTargetError
		var readErr *secret.ResolvedReadError
		if errors.As(o.Err, &unresolvable) || errors.As(o.Err, &unwritable) || errors.As(o.Err, &readErr) {
			t.Errorf("Outcomes[%d] (%s) = %#v, want the resolver's walker-typed error withheld", i, o.Path, o.Err)
		}
	}
	for i, e := range result.Errors[:3] {
		var rfe *secret.ResolutionFailedError
		if !errors.As(e, &rfe) || rfe.Scheme != "wrapper" {
			t.Errorf("Errors[%d] = %v, want the registry's *ResolutionFailedError kept as raised", i, e)
		}
	}
	for i, o := range result.Outcomes {
		rendered := fmt.Sprintf("%+v %#v %s", o, o.Err, o.Err.Error())
		if u := errors.Unwrap(o.Err); u != nil {
			rendered += fmt.Sprintf(" %#v %s", u, u.Error())
		}
		if strings.Contains(rendered, wrapperDetail) || strings.Contains(rendered, wrapperScheme) {
			t.Errorf("Outcomes[%d] (%s) discloses resolver detail: %s", i, o.Path, rendered)
		}
	}
	var rfe *secret.ResolutionFailedError
	var missing *secret.SecretNotFoundError
	if o := result.Outcomes[3]; o.Path != "Missing" || !errors.As(o.Err, &rfe) || rfe.Scheme != "wrapper" || !errors.As(o.Err, &missing) || missing.Scheme != "wrapper" || missing.Name != "" {
		t.Errorf("Outcomes[3] = %+v, want Missing with a SecretNotFoundError naming the registry's scheme", o)
	}
}

// TestProcess_Outcomes_NaNMapKeyDoesNotPanic pins #2670: a map entry whose key
// does not equal itself is walked from its iterated value, not looked up by
// key, and since it cannot be written back its reference is recorded as an
// unwritable failure, neither fetched nor duplicated into the map.
func TestProcess_Outcomes_NaNMapKeyDoesNotPanic(t *testing.T) {
	type config struct {
		M map[float64]string
	}
	ref := vaultScheme + "nan"
	cfg := &config{M: map[float64]string{math.NaN(): ref, 1: "plain"}}

	reg, rec := newRecordingVaultRegistry()
	result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(rec.calls) != 0 {
		t.Errorf("Resolve calls = %v, want none: the NaN entry's reference is never fetched", rec.calls)
	}
	if len(result.Outcomes) != 1 {
		t.Fatalf("Outcomes = %+v, want the NaN entry only", result.Outcomes)
	}
	var unwritable *secret.UnwritableTargetError
	// NaN sorts before every number, so the entry is M[#0].
	if o := result.Outcomes[0]; o.Path != "M[#0]" || o.State != secret.ReferenceFailed || !errors.As(o.Err, &unwritable) || unwritable.Path != "M[#0]" {
		t.Errorf("Outcomes[0] = %+v, want M[#0] failed with *UnwritableTargetError", o)
	}
	if result.Resolved != 0 || len(result.Unresolved) != 1 || len(result.Errors) != 1 {
		t.Errorf("Resolved = %d, Unresolved = %v, Errors = %v, want the NaN entry unresolved", result.Resolved, result.Unresolved, result.Errors)
	}
	if len(cfg.M) != 2 {
		t.Fatalf("map has %d entries, want 2: nothing written beside the NaN key", len(cfg.M))
	}
	for k, v := range cfg.M {
		if math.IsNaN(k) && v != ref {
			t.Errorf("NaN entry = %q, want the reference left in place", v)
		}
	}
}

// TestProcess_Outcomes_KeysFormattingAlikeKeepPositions pins #2670: distinct
// keys of a map[any] that format alike (the int 1 and the string "1") keep the
// same outcome positions on every walk.
func TestProcess_Outcomes_KeysFormattingAlikeKeepPositions(t *testing.T) {
	type config struct {
		M map[any]string
	}
	for run := 0; run < 50; run++ {
		cfg := &config{M: map[any]string{1: brokenScheme + "int", "1": vaultScheme + "string"}}
		reg := newVaultRegistry()
		reg.Register(brokenResolver{})
		result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if len(result.Outcomes) != 2 {
			t.Fatalf("run %d: Outcomes = %+v, want 2", run, result.Outcomes)
		}
		// Ordered by dynamic type first: int before string.
		if o := result.Outcomes[0]; o.Path != "M[#0]" || o.State != secret.ReferenceFailed {
			t.Fatalf("run %d: Outcomes[0] = %+v, want M[#0] (the int key) failed", run, o)
		}
		if o := result.Outcomes[1]; o.Path != "M[#1]" || o.State != secret.ReferenceResolved {
			t.Fatalf("run %d: Outcomes[1] = %+v, want M[#1] (the string key) resolved", run, o)
		}
	}
}


// localKeyA and localKeyB return keys of two distinct function-local types
// that share a package path, a name and a shape.
func localKeyA(s string) any { type key string; return key(s) }

func localKeyB(s string) any { type key string; return key(s) }

// TestProcess_Outcomes_SameNamedLocalKeyTypesKeepPositions pins #2751: keys of
// two same-named function-local types are ordered by what they hold, not by
// where the build placed their types, so the key holding "a" comes first
// whichever of the two types it has.
func TestProcess_Outcomes_SameNamedLocalKeyTypesKeepPositions(t *testing.T) {
	type config struct {
		M map[any]string
	}
	cases := []struct {
		name         string
		first, other any
	}{
		{"a of type A", localKeyA("a"), localKeyB("b")},
		{"a of type B", localKeyB("a"), localKeyA("b")},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config{M: map[any]string{tc.first: brokenScheme + "a", tc.other: vaultScheme + "b"}}
			reg := newVaultRegistry()
			reg.Register(brokenResolver{})
			result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
			if err != nil {
				t.Fatalf("Process: %v", err)
			}
			if len(result.Outcomes) != 2 {
				t.Fatalf("Outcomes = %+v, want 2", result.Outcomes)
			}
			if o := result.Outcomes[0]; o.Path != "M[#0]" || o.State != secret.ReferenceFailed {
				t.Fatalf("Outcomes[0] = %+v, want M[#0] (the key holding a) failed", o)
			}
			if o := result.Outcomes[1]; o.Path != "M[#1]" || o.State != secret.ReferenceResolved {
				t.Fatalf("Outcomes[1] = %+v, want M[#1] (the key holding b) resolved", o)
			}
		})
	}
}

// tokenScheme is claimed by tokenResolver, which fails every reference. It
// sorts between vaultPlaintext and vaultScheme, so a value that resolves from
// a vault reference to vaultPlaintext moves past a token reference.
const tokenScheme = "token://"

type tokenResolver struct{}

func (tokenResolver) Scheme() string { return "token" }

func (tokenResolver) CanResolve(raw string) bool { return strings.HasPrefix(raw, tokenScheme) }

func (tokenResolver) Resolve(context.Context, string) (*secret.SecretValue, error) {
	return nil, errors.New("token backend unavailable")
}

// deepKey nests a key below a chain of interfaces.
type deepKey struct {
	Next any
}

// newDeepKey returns a deepKey whose leaf, below levels interfaces, is leaf.
func newDeepKey(leaf, levels int) deepKey {
	var next any = leaf
	for i := 1; i < levels; i++ {
		next = deepKey{Next: next}
	}
	return deepKey{Next: next}
}

// walkOutcomes walks cfg once with proc and returns the outcomes.
func walkOutcomes(t *testing.T, proc *secret.ConfigProcessor, cfg any) []secret.ReferenceOutcome {
	t.Helper()
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	return result.Outcomes
}

// wantOutcomes fails t unless got holds, in order, an outcome at each path of
// want in the state want gives it.
func wantOutcomes(t *testing.T, walk string, got []secret.ReferenceOutcome, want []secret.ReferenceOutcome) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: Outcomes = %+v, want %d", walk, got, len(want))
	}
	for i := range want {
		if got[i].Path != want[i].Path || got[i].State != want[i].State {
			t.Errorf("%s: Outcomes[%d] = %+v, want %s %v", walk, i, got[i], want[i].Path, want[i].State)
		}
	}
}

// TestProcess_Outcomes_DeepKeysResolveAndKeepPositions pins #2670: two
// distinct keys that differ only 80 interfaces down are told apart by the key
// comparison, which has no depth bound, so both entries resolve, and each
// keeps the position its key gives it whatever the values are: the first walk
// resolves both, and on later walks the key with the smaller leaf stays at #0
// even when its value sorts after the other's.
func TestProcess_Outcomes_DeepKeysResolveAndKeepPositions(t *testing.T) {
	type config struct {
		M map[deepKey]string
	}
	low, high := newDeepKey(1, 80), newDeepKey(2, 80)
	cfg := &config{M: map[deepKey]string{low: vaultScheme + "b", high: vaultScheme + "a"}}
	reg := newVaultRegistry()
	reg.Register(tokenResolver{})
	proc := secret.NewConfigProcessor(reg)

	wantOutcomes(t, "walk 1", walkOutcomes(t, proc, cfg), []secret.ReferenceOutcome{
		{Path: "M[#0]", State: secret.ReferenceResolved},
		{Path: "M[#1]", State: secret.ReferenceResolved},
	})
	if cfg.M[low] != vaultPlaintext || cfg.M[high] != vaultPlaintext {
		t.Fatalf("walk 1: M = %v, want both entries resolved", cfg.M)
	}

	// "token://" sorts before "vault://", so ordering these entries by value
	// would put high first.
	cfg.M[low], cfg.M[high] = vaultScheme+"a", tokenScheme+"b"
	wantOutcomes(t, "walk 2", walkOutcomes(t, proc, cfg), []secret.ReferenceOutcome{
		{Path: "M[#0]", State: secret.ReferenceResolved},
		{Path: "M[#1]", State: secret.ReferenceFailed},
	})
	wantOutcomes(t, "walk 3", walkOutcomes(t, proc, cfg), []secret.ReferenceOutcome{
		{Path: "M[#1]", State: secret.ReferenceFailed},
	})
	if cfg.M[low] != vaultPlaintext || cfg.M[high] != tokenScheme+"b" {
		t.Errorf("M = %v, want low resolved and high left as its reference", cfg.M)
	}
}

// cycleNode is reached from a map key through a pointer and holds that key
// again, so following the pointer would never end.
type cycleNode struct {
	Key any
}

// newCycleKey returns a key whose interface holds a pointer to a node that
// holds the key itself.
func newCycleKey() deepKey {
	n := &cycleNode{}
	k := deepKey{Next: n}
	n.Key = k
	return k
}

// TestProcess_Outcomes_SelfReferencingKeysOrder pins #2670: a key that reaches
// itself through a pointer is ordered by the pointer's address, never by what
// it points at, so the walk ends, both entries are written under their keys,
// and the entry left unresolved keeps its position on a second walk.
func TestProcess_Outcomes_SelfReferencingKeysOrder(t *testing.T) {
	type config struct {
		M map[deepKey]string
	}
	vaultKey, tokenKey := newCycleKey(), newCycleKey()
	cfg := &config{M: map[deepKey]string{vaultKey: vaultScheme + "a", tokenKey: tokenScheme + "b"}}
	reg := newVaultRegistry()
	reg.Register(tokenResolver{})
	proc := secret.NewConfigProcessor(reg)

	first := walkOutcomes(t, proc, cfg)
	if len(first) != 2 {
		t.Fatalf("walk 1: Outcomes = %+v, want both entries", first)
	}
	failed := first[0]
	if failed.State != secret.ReferenceFailed {
		failed = first[1]
	}
	if cfg.M[vaultKey] != vaultPlaintext || cfg.M[tokenKey] != tokenScheme+"b" {
		t.Fatalf("walk 1: M = %v, want the vault entry resolved and the token entry left", cfg.M)
	}
	wantOutcomes(t, "walk 2", walkOutcomes(t, proc, cfg), []secret.ReferenceOutcome{
		{Path: failed.Path, State: secret.ReferenceFailed},
	})
}
