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
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secret"
)

// brokenScheme is claimed by brokenResolver, whose backend is always down.
const brokenScheme = "broken://"

// errBrokenBackend is the error brokenResolver returns for every reference.
var errBrokenBackend = errors.New("broken backend unavailable")

// brokenResolver claims only "broken://" references and fails every one.
type brokenResolver struct{}

func (brokenResolver) Scheme() string { return "broken" }

func (brokenResolver) CanResolve(raw string) bool { return strings.HasPrefix(raw, brokenScheme) }

func (brokenResolver) Resolve(context.Context, string) (*secret.SecretValue, error) {
	return nil, errBrokenBackend
}

type outcomeConfig struct {
	Good   *secret.SecretValue
	Bad    *secret.SecretValue
	Legacy string
	Host   string
}

func TestProcess_Outcomes_ResolvedFailedSkipped(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&vaultResolver{})
	reg.Register(brokenResolver{})

	cfg := &outcomeConfig{
		Good:   &secret.SecretValue{Raw: vaultScheme + "good"},
		Bad:    &secret.SecretValue{Raw: brokenScheme + "bad"},
		Legacy: vaultScheme + "legacy",
		Host:   "db.example.com",
	}

	result, err := secret.NewConfigProcessor(reg, secret.WithNoPlaintextStrings()).
		Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("err = %v, want ErrUnresolvedSecretURI (a protected target failed)", err)
	}
	if result == nil {
		t.Fatal("result is nil")
	}

	want := []struct {
		path  string
		state secret.ReferenceState
	}{
		{"Good", secret.ReferenceResolved},
		{"Bad", secret.ReferenceFailed},
		{"Legacy", secret.ReferenceSkipped},
	}
	if len(result.Outcomes) != len(want) {
		t.Fatalf("Outcomes = %+v, want %d entries", result.Outcomes, len(want))
	}
	for i, w := range want {
		got := result.Outcomes[i]
		if got.Path != w.path || got.State != w.state {
			t.Errorf("Outcomes[%d] = {%q %v}, want {%q %v}", i, got.Path, got.State, w.path, w.state)
		}
		if w.state != secret.ReferenceFailed && got.Err != nil {
			t.Errorf("Outcomes[%d].Err = %v, want nil for state %v", i, got.Err, got.State)
		}
	}

	// The failing outcome carries its own field's error, reduced to the
	// failing resolver's scheme.
	if bad := result.Outcomes[1]; !isWithheldResolverFailure(bad.Err, "broken") {
		t.Errorf("failing outcome Err = %v, want a broken resolver failure", bad.Err)
	}

	// The existing fields keep their meaning.
	if result.Resolved != 1 {
		t.Errorf("Resolved = %d, want 1", result.Resolved)
	}
	if fmt.Sprint(result.Unresolved) != "[Bad Legacy]" {
		t.Errorf("Unresolved = %v, want [Bad Legacy]", result.Unresolved)
	}
	if fmt.Sprint(result.ProtectedUnresolved) != "[Bad]" {
		t.Errorf("ProtectedUnresolved = %v, want [Bad]", result.ProtectedUnresolved)
	}
	if fmt.Sprint(result.PlaintextSkipped) != "[Legacy]" {
		t.Errorf("PlaintextSkipped = %v, want [Legacy]", result.PlaintextSkipped)
	}
	if len(result.Errors) != 1 || !errors.Is(result.Errors[0], errBrokenBackend) {
		t.Errorf("Errors = %v, want exactly the broken backend error", result.Errors)
	}

	// The resolved target really resolved, and no outcome contains it.
	if got := plaintextOf(t, cfg.Good); got != vaultPlaintext {
		t.Fatalf("Good resolved to %q, want %q", got, vaultPlaintext)
	}
	for i, o := range result.Outcomes {
		rendered := fmt.Sprintf("%+v %#v", o, o)
		if o.Err != nil {
			rendered += " " + o.Err.Error()
		}
		if strings.Contains(rendered, vaultPlaintext) {
			t.Errorf("Outcomes[%d] contains the resolved secret: %s", i, rendered)
		}
	}
}

func TestProcess_Outcomes_PlainStringsAndMaps(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&vaultResolver{})
	reg.Register(brokenResolver{})

	cfg := &mixedConfig{
		Legacy: vaultScheme + "legacy",
		Extra:  map[string]string{"api": brokenScheme + "api"},
	}

	result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(result.Outcomes) != 2 {
		t.Fatalf("Outcomes = %+v, want 2 entries", result.Outcomes)
	}
	if o := result.Outcomes[0]; o.Path != "Legacy" || o.State != secret.ReferenceResolved || o.Err != nil {
		t.Errorf("Outcomes[0] = %+v, want Legacy resolved", o)
	}
	if o := result.Outcomes[1]; o.Path != "Extra[#0]" || o.State != secret.ReferenceFailed || !isWithheldResolverFailure(o.Err, "broken") {
		t.Errorf("Outcomes[1] = %+v, want Extra[#0] failed by the broken resolver", o)
	}
	for i, o := range result.Outcomes {
		if strings.Contains(fmt.Sprintf("%+v", o), vaultPlaintext) {
			t.Errorf("Outcomes[%d] contains the resolved secret", i)
		}
	}
}

func TestProcess_Outcomes_EmptyWhenNoReferences(t *testing.T) {
	cfg := &outcomeConfig{Host: "db.example.com"}
	result, err := secret.NewConfigProcessor(newVaultRegistry()).Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if result.Outcomes == nil || len(result.Outcomes) != 0 {
		t.Errorf("Outcomes = %#v, want an empty non-nil slice", result.Outcomes)
	}
}

// boxedTarget holds a protected target; stored by value in a map[string]any it
// is unaddressable, so the walk reaches the target but cannot write to it.
type boxedTarget struct {
	S secret.SecretValue
}

func TestProcess_Outcomes_EmptyProtectedTargetHasNone(t *testing.T) {
	type config struct {
		Required secret.SecretValue
		Boxed    map[string]any
	}
	cfg := &config{Boxed: map[string]any{
		"empty": boxedTarget{},
		"ref":   boxedTarget{S: secret.SecretValue{Raw: vaultScheme + "boxed"}},
	}}

	result, err := secret.NewConfigProcessor(newVaultRegistry()).Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("err = %v, want ErrUnresolvedSecretURI: empty protected targets still fail closed", err)
	}

	// The empty targets keep their fail-closed aggregate entries...
	for _, path := range []string{"Required", "Boxed[empty].S", "Boxed[ref].S"} {
		found := false
		for _, p := range result.ProtectedUnresolved {
			found = found || p == path
		}
		if !found {
			t.Errorf("ProtectedUnresolved = %v, want it to contain %q", result.ProtectedUnresolved, path)
		}
	}
	if len(result.Errors) != 3 {
		t.Errorf("Errors = %v, want one per unresolved protected target", result.Errors)
	}

	// ...but only the target that held a reference has an outcome.
	if len(result.Outcomes) != 1 {
		t.Fatalf("Outcomes = %+v, want only the boxed reference", result.Outcomes)
	}
	o := result.Outcomes[0]
	var unwritable *secret.UnwritableTargetError
	// "ref" is the second key in sorted order, so its entry is Boxed[#1].
	if o.Path != "Boxed[#1].S" || o.State != secret.ReferenceFailed || !errors.As(o.Err, &unwritable) || unwritable.Path != "Boxed[#1].S" {
		t.Errorf("Outcomes[0] = %+v, want Boxed[#1].S failed with *UnwritableTargetError", o)
	}
}

// TestProcess_Outcomes_InlineProtectedTargetHasNone pins #2621: a protected
// target holding an inline value — a bare password, a "literal://" secret or a
// scheme no resolver claims — still fails closed, but it held no reference, so
// it adds nothing to the outcome report, on the addressable path and on the
// unwritable one alike.
func TestProcess_Outcomes_InlineProtectedTargetHasNone(t *testing.T) {
	const bare = "hunter2-bare-password"
	type config struct {
		Bare      secret.SecretValue
		Literal   secret.SecretValue
		Unclaimed secret.SecretValue
		Boxed     map[string]any
	}
	cfg := &config{
		Bare:      secret.SecretValue{Raw: bare},
		Literal:   secret.SecretValue{Raw: "literal://" + bare},
		Unclaimed: secret.SecretValue{Raw: "nobody://" + bare},
		Boxed: map[string]any{
			"bare": boxedTarget{S: secret.SecretValue{Raw: bare}},
			"ref":  boxedTarget{S: secret.SecretValue{Raw: vaultScheme + "boxed"}},
		},
	}

	result, err := secret.NewConfigProcessor(newVaultRegistry()).Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("err = %v, want ErrUnresolvedSecretURI: inline protected targets still fail closed", err)
	}
	if len(result.ProtectedUnresolved) != 5 || len(result.Errors) != 5 {
		t.Errorf("ProtectedUnresolved = %v, Errors = %v, want all five targets failed closed",
			result.ProtectedUnresolved, result.Errors)
	}
	if len(result.Outcomes) != 1 {
		t.Fatalf("Outcomes = %+v, want only the boxed reference", result.Outcomes)
	}
	var unwritable *secret.UnwritableTargetError
	if o := result.Outcomes[0]; o.State != secret.ReferenceFailed || !errors.As(o.Err, &unwritable) {
		t.Errorf("Outcomes[0] = %+v, want the boxed reference failed with *UnwritableTargetError", o)
	}
}

func TestProcess_Outcomes_InterfaceHeldReferenceIsSkipped(t *testing.T) {
	type config struct {
		Any   any
		Extra map[string]any
		Host  any
	}
	ref := vaultScheme + "boxed"
	cfg := &config{Any: ref, Extra: map[string]any{"api": ref}, Host: "db.example.com"}

	result, err := secret.NewConfigProcessor(newVaultRegistry()).Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}

	// Resolution behaviour and the aggregates are unchanged: the references
	// stay in place and nothing is counted.
	if cfg.Any != ref || cfg.Extra["api"] != ref {
		t.Errorf("config = %+v, want both references left in place", cfg)
	}
	if result.Resolved != 0 || len(result.Unresolved) != 0 || len(result.Errors) != 0 {
		t.Errorf("Resolved = %d, Unresolved = %v, Errors = %v, want none", result.Resolved, result.Unresolved, result.Errors)
	}

	// Each reference is reported as skipped; the non-reference is not.
	want := []string{"Any", "Extra[#0]"}
	if len(result.Outcomes) != len(want) {
		t.Fatalf("Outcomes = %+v, want %v skipped", result.Outcomes, want)
	}
	for i, path := range want {
		o := result.Outcomes[i]
		if o.Path != path || o.State != secret.ReferenceSkipped || o.Err != nil {
			t.Errorf("Outcomes[%d] = %+v, want %q skipped with no Err", i, o, path)
		}
	}
}

// TestProcess_Outcomes_MapKeysNeverSerialized pins #2621: a map keyed by a
// token must not disclose the token through Outcomes, whether the outcome is
// skipped, failed or carries a walker error naming its path, and however the
// outcomes are rendered or serialized. The aggregates keep their key paths.
func TestProcess_Outcomes_MapKeysNeverSerialized(t *testing.T) {
	const marker = "outcome-map-key-marker"
	type config struct {
		Any    map[string]any
		Plain  map[string]string
		Boxed  map[string]any
		Nested map[string]map[string]string
	}
	cfg := &config{
		Any:    map[string]any{marker: vaultScheme + "any"},
		Plain:  map[string]string{marker: brokenScheme + "plain"},
		Boxed:  map[string]any{marker: boxedTarget{S: secret.SecretValue{Raw: vaultScheme + "boxed"}}},
		Nested: map[string]map[string]string{marker: {"inner": vaultScheme + "nested"}},
	}
	reg := newVaultRegistry()
	reg.Register(brokenResolver{})

	result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("err = %v, want ErrUnresolvedSecretURI (the boxed target is unwritable)", err)
	}

	want := map[string]secret.ReferenceState{
		"Any[#0]":        secret.ReferenceSkipped,
		"Plain[#0]":      secret.ReferenceFailed,
		"Boxed[#0].S":    secret.ReferenceFailed,
		"Nested[#0][#0]": secret.ReferenceResolved,
	}
	if len(result.Outcomes) != len(want) {
		t.Fatalf("Outcomes = %+v, want %d", result.Outcomes, len(want))
	}
	for _, o := range result.Outcomes {
		if st, ok := want[o.Path]; !ok || st != o.State {
			t.Errorf("outcome %+v, want one of %v", o, want)
		}
	}

	encoded, err := json.Marshal(result.Outcomes)
	if err != nil {
		t.Fatalf("json.Marshal(Outcomes): %v", err)
	}
	rendered := fmt.Sprintf("%s %+v %#v", encoded, result.Outcomes, result.Outcomes)
	for _, o := range result.Outcomes {
		if o.Err != nil {
			rendered += " " + o.Err.Error()
		}
	}
	if strings.Contains(rendered, marker) {
		t.Errorf("Outcomes disclose the map key: %s", rendered)
	}

	// The aggregates still name the entry by its key, as before.
	for _, path := range []string{"Plain[" + marker + "]", "Boxed[" + marker + "].S"} {
		found := false
		for _, p := range result.Unresolved {
			found = found || p == path
		}
		if !found {
			t.Errorf("Unresolved = %v, want it to contain %q", result.Unresolved, path)
		}
	}
}

// TestProcess_Outcomes_MapEntryPathsFollowKeyOrder pins that a map entry's
// outcome position is its key's place in sorted order, the same on every walk.
func TestProcess_Outcomes_MapEntryPathsFollowKeyOrder(t *testing.T) {
	type config struct{ Extra map[string]string }
	for run := 0; run < 5; run++ {
		cfg := &config{Extra: map[string]string{
			"c": brokenScheme + "c", "a": vaultScheme + "a", "b": "plain",
		}}
		reg := newVaultRegistry()
		reg.Register(brokenResolver{})
		result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		got := fmt.Sprint(result.Outcomes[0].Path, result.Outcomes[0].State, " ", result.Outcomes[1].Path, result.Outcomes[1].State)
		want := fmt.Sprint("Extra[#0]", secret.ReferenceResolved, " ", "Extra[#2]", secret.ReferenceFailed)
		if len(result.Outcomes) != 2 || got != want {
			t.Fatalf("run %d: Outcomes = %+v, want %s", run, result.Outcomes, want)
		}
	}
}

// isWithheldResolverFailure reports whether err is the outcome form of a
// resolver failure: a *ResolutionFailedError naming scheme, with neither the
// reference nor the resolver's own error.
func isWithheldResolverFailure(err error, scheme string) bool {
	var rfe *secret.ResolutionFailedError
	return errors.As(err, &rfe) && rfe.Scheme == scheme && rfe.Raw == "" &&
		!errors.Is(err, errBrokenBackend) && !errors.Is(err, errLeakyBackend)
}

// leakyScheme is claimed by leakyResolver, whose errors quote credential material.
const leakyScheme = "leaky://"

// leakyCredential is the credential material leakyResolver puts in its error.
const leakyCredential = "s3cr3t-token-from-post-fetch-validation"

// errLeakyBackend is the error leakyResolver returns: it quotes the credential.
var errLeakyBackend = errors.New("validation rejected fetched value " + leakyCredential)

// leakyResolver fails every reference with an error that contains credential material.
type leakyResolver struct{}

func (leakyResolver) Scheme() string { return "leaky" }

func (leakyResolver) CanResolve(raw string) bool { return strings.HasPrefix(raw, leakyScheme) }

func (leakyResolver) Resolve(context.Context, string) (*secret.SecretValue, error) {
	return nil, errLeakyBackend
}

func TestProcess_Outcomes_WithholdResolverErrors(t *testing.T) {
	type config struct {
		Protected *secret.SecretValue
		Legacy    string
		Extra     map[string]string
	}
	reg := secret.NewResolverRegistry()
	reg.Register(leakyResolver{})
	cfg := &config{
		Protected: &secret.SecretValue{Raw: leakyScheme + "protected"},
		Legacy:    leakyScheme + "legacy",
		Extra:     map[string]string{"api": leakyScheme + "api"},
	}

	result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("err = %v, want ErrUnresolvedSecretURI", err)
	}

	// The legacy Errors slice keeps the original resolver errors.
	if len(result.Errors) != 3 {
		t.Fatalf("Errors = %v, want 3", result.Errors)
	}
	for i, e := range result.Errors {
		var rfe *secret.ResolutionFailedError
		if !errors.As(e, &rfe) || !errors.Is(e, errLeakyBackend) || rfe.Raw == "" {
			t.Errorf("Errors[%d] = %v, want the original ResolutionFailedError with its reference and cause", i, e)
		}
	}

	// Each outcome carries a sanitized diagnostic for its own field.
	if len(result.Outcomes) != 3 {
		t.Fatalf("Outcomes = %+v, want 3", result.Outcomes)
	}
	for i, o := range result.Outcomes {
		if o.State != secret.ReferenceFailed {
			t.Errorf("Outcomes[%d] state = %v, want ReferenceFailed", i, o.State)
		}
		var rfe *secret.ResolutionFailedError
		if !errors.As(o.Err, &rfe) || rfe.Scheme != "leaky" || rfe.Raw != "" || errors.Is(o.Err, errLeakyBackend) {
			t.Errorf("Outcomes[%d].Err = %#v, want a leaky ResolutionFailedError without reference or cause", i, o.Err)
		}
		rendered := fmt.Sprintf("%+v %#v %s", o, o, o.Err.Error())
		if strings.Contains(rendered, leakyCredential) || strings.Contains(rendered, leakyScheme) {
			t.Errorf("Outcomes[%d] discloses resolver detail: %s", i, rendered)
		}
	}
}

// categoryScheme is claimed by categoryResolver, which fails each reference
// with the kind of error its name asks for, quoting categoryDetail every time.
const categoryScheme = "category://"

// categoryDetail is credential-like detail categoryResolver puts in each error.
const categoryDetail = "name-or-token-9f1c"

type categoryResolver struct{}

func (categoryResolver) Scheme() string { return "category" }

func (categoryResolver) CanResolve(raw string) bool { return strings.HasPrefix(raw, categoryScheme) }

func (categoryResolver) Resolve(_ context.Context, raw string) (*secret.SecretValue, error) {
	switch strings.TrimPrefix(raw, categoryScheme) {
	case "invalid":
		return nil, &secret.InvalidSecretURIError{Raw: raw + categoryDetail}
	case "missing":
		return nil, &secret.SecretNotFoundError{Scheme: "category", Name: categoryDetail}
	case "cancelled":
		return nil, fmt.Errorf("fetch %s: %w", categoryDetail, context.Canceled)
	default:
		return nil, errors.New("backend down while fetching " + categoryDetail)
	}
}

// TestProcess_Outcomes_KeepFailureCategory pins #2621: an outcome withholds a
// resolver's message, name and reference, but keeps what kind of failure it
// was, so a caller can tell a field that needs a configuration fix from one
// whose backend needs a retry.
func TestProcess_Outcomes_KeepFailureCategory(t *testing.T) {
	type config struct {
		Invalid   *secret.SecretValue
		Missing   string
		Cancelled *secret.SecretValue
		Down      map[string]string
	}
	reg := secret.NewResolverRegistry()
	reg.Register(categoryResolver{})
	cfg := &config{
		Invalid:   &secret.SecretValue{Raw: categoryScheme + "invalid"},
		Missing:   categoryScheme + "missing",
		Cancelled: &secret.SecretValue{Raw: categoryScheme + "cancelled"},
		Down:      map[string]string{"api": categoryScheme + "down"},
	}

	result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("err = %v, want ErrUnresolvedSecretURI", err)
	}
	if len(result.Outcomes) != 4 {
		t.Fatalf("Outcomes = %+v, want 4", result.Outcomes)
	}
	category := func(e error) string {
		var invalid *secret.InvalidSecretURIError
		var missing *secret.SecretNotFoundError
		switch {
		case errors.As(e, &invalid):
			return "invalid"
		case errors.As(e, &missing):
			if missing.Scheme != "category" {
				return "missing with scheme " + missing.Scheme
			}
			return "missing"
		case errors.Is(e, context.Canceled):
			return "cancelled"
		default:
			return "backend"
		}
	}
	want := []string{"invalid", "missing", "cancelled", "backend"}
	for i, o := range result.Outcomes {
		var rfe *secret.ResolutionFailedError
		if o.State != secret.ReferenceFailed || !errors.As(o.Err, &rfe) || rfe.Scheme != "category" || rfe.Raw != "" {
			t.Errorf("Outcomes[%d] = %+v, want a category ResolutionFailedError without reference", i, o)
			continue
		}
		if got := category(o.Err); got != want[i] {
			t.Errorf("Outcomes[%d] (%s) category = %s, want %s", i, o.Path, got, want[i])
		}
		rendered := fmt.Sprintf("%+v %#v %s", o, o.Err, o.Err.Error())
		if strings.Contains(rendered, categoryDetail) || strings.Contains(rendered, categoryScheme) {
			t.Errorf("Outcomes[%d] discloses resolver detail: %s", i, rendered)
		}
	}
	// The aggregate Errors keep the resolver's original errors.
	for i, e := range result.Errors {
		if !strings.Contains(e.Error(), categoryDetail) {
			t.Errorf("Errors[%d] = %v, want the original resolver error", i, e)
		}
	}
}
