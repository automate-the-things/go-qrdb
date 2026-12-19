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
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/secret"
)

// errFailingResolve is a sentinel returned by the failing resolver below.
var errFailingResolve = errors.New("backend unavailable")

// failingResolver always claims CanResolve but returns an error from Resolve.
type failingResolver struct{ scheme string }

func (r *failingResolver) Scheme() string           { return r.scheme }
func (r *failingResolver) CanResolve(_ string) bool { return true }
func (r *failingResolver) Resolve(_ context.Context, raw string) (*secret.SecretValue, error) {
	return nil, errFailingResolve
}

// ---------- Process: basic struct walking ----------

type flatConfig struct {
	Password string
	Host     string
}

type nestedConfig struct {
	DB     dbConfig
	APIKey string
}

type dbConfig struct {
	Password string
	Port     int
}

func TestConfigProcessor_ResolvesNestedStruct(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("db-secret")})

	cfg := &nestedConfig{
		DB:     dbConfig{Password: "cred://db-pass", Port: 5432},
		APIKey: "cred://api-key",
	}
	proc := secret.NewConfigProcessor(reg)
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if result.Resolved != 2 {
		t.Errorf("Resolved = %d, want 2", result.Resolved)
	}
	if cfg.DB.Password != "db-secret" {
		t.Errorf("DB.Password = %q, want db-secret", cfg.DB.Password)
	}
	if cfg.APIKey != "db-secret" {
		t.Errorf("APIKey = %q, want db-secret", cfg.APIKey)
	}
	if cfg.DB.Port != 5432 {
		t.Error("non-string fields must not be modified")
	}
}

func TestConfigProcessor_SkipsNonSecretURIStrings(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("secret")})

	cfg := &flatConfig{
		Password: "cred://real-secret",
		Host:     "db.example.com",
	}
	proc := secret.NewConfigProcessor(reg)
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if result.Resolved != 1 {
		t.Errorf("Resolved = %d, want 1 (only the URI field)", result.Resolved)
	}
	if cfg.Host != "db.example.com" {
		t.Errorf("non-URI host must not change, got %q", cfg.Host)
	}
}

func TestConfigProcessor_ResolvesPointerToStruct(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("ptr-secret")})

	inner := &dbConfig{Password: "cred://pass"}
	type wrapperConfig struct {
		Inner *dbConfig
	}
	cfg := &wrapperConfig{Inner: inner}
	proc := secret.NewConfigProcessor(reg)
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if result.Resolved != 1 {
		t.Errorf("Resolved = %d, want 1", result.Resolved)
	}
	if inner.Password != "ptr-secret" {
		t.Errorf("Password = %q, want ptr-secret", inner.Password)
	}
}

func TestConfigProcessor_ResolvesSliceElements(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("elem-secret")})

	type sliceCfg struct {
		Secrets []string
	}
	cfg := &sliceCfg{Secrets: []string{"cred://a", "plain", "cred://b"}}
	proc := secret.NewConfigProcessor(reg)
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if result.Resolved != 2 {
		t.Errorf("Resolved = %d, want 2", result.Resolved)
	}
	if cfg.Secrets[1] != "plain" {
		t.Error("non-URI element must not change")
	}
}

func TestConfigProcessor_ResolvesMapStringValues(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("map-secret")})

	type mapCfg struct {
		Params map[string]string
	}
	cfg := &mapCfg{Params: map[string]string{
		"password": "cred://db-pass",
		"host":     "db.local",
	}}
	proc := secret.NewConfigProcessor(reg)
	result, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if result.Resolved != 1 {
		t.Errorf("Resolved = %d, want 1", result.Resolved)
	}
	if cfg.Params["password"] != "map-secret" {
		t.Errorf("Params[password] = %q, want map-secret", cfg.Params["password"])
	}
	if cfg.Params["host"] != "db.local" {
		t.Error("non-URI map value must not change")
	}
}

// ---------- WithFailClosed ----------

func TestConfigProcessor_WithFailClosed_ErrorOnUnresolved(t *testing.T) {
	reg := secret.NewResolverRegistry()
	// Resolver always claims CanResolve but always fails.
	reg.Register(&failingResolver{scheme: "failing"})

	cfg := &flatConfig{Password: "failing://secret"}
	proc := secret.NewConfigProcessor(reg, secret.WithFailClosed())

	result, err := proc.Process(context.Background(), cfg)
	if result == nil {
		t.Fatal("result must not be nil even when returning an error")
	}
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Errorf("expected ErrUnresolvedSecretURI, got %v", err)
	}
	if len(result.Unresolved) == 0 {
		t.Error("Unresolved must be non-empty")
	}
	if len(result.Errors) == 0 {
		t.Error("Errors must be non-empty")
	}
}

func TestConfigProcessor_WithFailClosed_NoErrorOnFullResolution(t *testing.T) {
	reg := secret.NewResolverRegistry()
	reg.Register(&fakeResolver{scheme: "cred", prefix: "cred://", value: []byte("ok")})

	cfg := &flatConfig{Password: "cred://pass"}
	proc := secret.NewConfigProcessor(reg, secret.WithFailClosed())

	_, err := proc.Process(context.Background(), cfg)
	if err != nil {
		t.Errorf("expected nil error when all secrets resolved, got %v", err)
	}
}

// ---------- Process input validation ----------

func TestConfigProcessor_NilCtx(t *testing.T) {
	proc := secret.NewConfigProcessor(secret.NewResolverRegistry())
	_, err := proc.Process(nil, &flatConfig{}) //nolint:staticcheck
	if !errors.Is(err, secret.ErrNilContext) {
		t.Errorf("expected ErrNilContext, got %v", err)
	}
}

func TestConfigProcessor_NilConfig(t *testing.T) {
	proc := secret.NewConfigProcessor(secret.NewResolverRegistry())
	_, err := proc.Process(context.Background(), nil)
	var pie *secret.ProcessorInputError
	if !errors.As(err, &pie) {
		t.Errorf("expected ProcessorInputError for nil config, got %T: %v", err, err)
	}
}

func TestConfigProcessor_NonPointerConfig(t *testing.T) {
	proc := secret.NewConfigProcessor(secret.NewResolverRegistry())
	cfg := flatConfig{}
	_, err := proc.Process(context.Background(), cfg)
	var pie *secret.ProcessorInputError
	if !errors.As(err, &pie) {
		t.Errorf("expected ProcessorInputError for non-pointer config, got %T: %v", err, err)
	}
}

func TestConfigProcessor_PointerToNonStruct(t *testing.T) {
	proc := secret.NewConfigProcessor(secret.NewResolverRegistry())
	s := "not a struct"
	_, err := proc.Process(context.Background(), &s)
	var pie *secret.ProcessorInputError
	if !errors.As(err, &pie) {
		t.Errorf("expected ProcessorInputError for pointer-to-non-struct, got %T: %v", err, err)
	}
}

// ---------- Process: struct values under a map key that cannot be written back ----------

// unwritableEntry is a map value walked under a NaN key: its fields can be
// read but never stored back into the map.
type unwritableEntry struct {
	Token string
	Ptr   *string
}

type unwritableEntryConfig struct {
	M map[float64]unwritableEntry
}

// TestConfigProcessor_WithFailClosed_RefusesUnwritableMapStructField pins
// #2670 review finding 1: a reference in a string field of a struct held under
// a NaN key is not fetched, fails as an *UnwritableTargetError and lands in
// Unresolved and Errors, so WithFailClosed refuses the config. A pointer field
// of the same struct reaches shared storage and still resolves.
func TestConfigProcessor_WithFailClosed_RefusesUnwritableMapStructField(t *testing.T) {
	ptrRef := vaultScheme + "via-pointer"
	cfg := &unwritableEntryConfig{M: map[float64]unwritableEntry{
		math.NaN(): {Token: vaultScheme + "token", Ptr: &ptrRef},
	}}

	reg, rec := newRecordingVaultRegistry()
	result, err := secret.NewConfigProcessor(reg, secret.WithFailClosed()).Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("Process err = %v, want ErrUnresolvedSecretURI", err)
	}
	if want := []string{vaultScheme + "via-pointer"}; !slices.Equal(rec.calls, want) {
		t.Errorf("Resolve calls = %v, want %v: the unwritable Token is never fetched", rec.calls, want)
	}
	if !slices.Equal(result.Unresolved, []string{"M[NaN].Token"}) {
		t.Errorf("Unresolved = %v, want [M[NaN].Token]", result.Unresolved)
	}
	var unwritable *secret.UnwritableTargetError
	if len(result.Errors) != 1 || !errors.As(result.Errors[0], &unwritable) || unwritable.Path != "M[NaN].Token" {
		t.Errorf("Errors = %v, want one *UnwritableTargetError at M[NaN].Token", result.Errors)
	} else if msg := unwritable.Error(); strings.Contains(msg, "protected") || !strings.HasSuffix(msg, "cannot be written at M[NaN].Token") {
		// Token is a plain string, not a protected SecretValue: the message
		// must fit both kinds of target.
		t.Errorf("Error() = %q, want wording that does not call a plain string target protected", msg)
	}
	if len(result.PlaintextSkipped) != 0 {
		t.Errorf("PlaintextSkipped = %v, want none without WithNoPlaintextStrings", result.PlaintextSkipped)
	}
	if result.Resolved != 1 || ptrRef != vaultPlaintext {
		t.Errorf("Resolved = %d, *Ptr = %q, want the pointer field resolved", result.Resolved, ptrRef)
	}
	var tokenOutcome *secret.ReferenceOutcome
	for i := range result.Outcomes {
		if result.Outcomes[i].Path == "M[#0].Token" {
			tokenOutcome = &result.Outcomes[i]
		}
	}
	if tokenOutcome == nil || tokenOutcome.State != secret.ReferenceFailed || !errors.As(tokenOutcome.Err, &unwritable) {
		t.Errorf("Outcomes = %+v, want M[#0].Token failed with *UnwritableTargetError", result.Outcomes)
	}
	for k, v := range cfg.M {
		if math.IsNaN(k) && v.Token != vaultScheme+"token" {
			t.Errorf("Token = %q, want the reference left in place", v.Token)
		}
	}
}

// TestConfigProcessor_NoPlaintextStrings_ReportsUnwritableMapStructField pins
// #2670 review finding 1 under WithNoPlaintextStrings: the field is recorded in
// PlaintextSkipped and Unresolved, as a string value under the same key is.
func TestConfigProcessor_NoPlaintextStrings_ReportsUnwritableMapStructField(t *testing.T) {
	cfg := &unwritableEntryConfig{M: map[float64]unwritableEntry{
		math.NaN(): {Token: vaultScheme + "token"},
	}}

	reg, rec := newRecordingVaultRegistry()
	result, err := secret.NewConfigProcessor(reg, secret.WithNoPlaintextStrings(), secret.WithFailClosed()).Process(context.Background(), cfg)
	if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
		t.Fatalf("Process err = %v, want ErrUnresolvedSecretURI", err)
	}
	if len(rec.calls) != 0 {
		t.Errorf("Resolve calls = %v, want none for an unwritable reference", rec.calls)
	}
	if !slices.Equal(result.PlaintextSkipped, []string{"M[NaN].Token"}) || !slices.Equal(result.Unresolved, []string{"M[NaN].Token"}) {
		t.Errorf("PlaintextSkipped = %v, Unresolved = %v, want [M[NaN].Token] in both", result.PlaintextSkipped, result.Unresolved)
	}
	if len(result.Errors) != 0 || result.Resolved != 0 {
		t.Errorf("Errors = %v, Resolved = %d, want none", result.Errors, result.Resolved)
	}
	if len(result.Outcomes) != 1 || result.Outcomes[0].Path != "M[#0].Token" || result.Outcomes[0].State != secret.ReferenceSkipped {
		t.Errorf("Outcomes = %+v, want M[#0].Token skipped", result.Outcomes)
	}
}

// unwritableAnyEntry is a map value walked under a NaN key whose reference
// sits behind an `any` field.
type unwritableAnyEntry struct {
	V any
}

type unwritableAnyInner struct {
	Token string
}

type unwritableAnyEntryConfig struct {
	M map[float64]unwritableAnyEntry
}

// TestConfigProcessor_WithFailClosed_RefusesUnwritableMapEntryInterface pins
// #2670 review round 6: an interface's non-pointer dynamic value inside a
// struct held under a NaN key stays in that entry's storage, so a reference in
// it, directly or in a struct it holds, fails as an *UnwritableTargetError and
// WithFailClosed refuses the config. A pointer in the same field reaches
// shared storage and still resolves.
func TestConfigProcessor_WithFailClosed_RefusesUnwritableMapEntryInterface(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    any
		path string
	}{
		{"string reference in an any field", vaultScheme + "token", "M[NaN].V"},
		{"struct holding a reference in an any field", unwritableAnyInner{Token: vaultScheme + "token"}, "M[NaN].V.Token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &unwritableAnyEntryConfig{M: map[float64]unwritableAnyEntry{math.NaN(): {V: tc.v}}}

			reg, rec := newRecordingVaultRegistry()
			result, err := secret.NewConfigProcessor(reg, secret.WithFailClosed()).Process(context.Background(), cfg)
			if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
				t.Fatalf("Process err = %v, want ErrUnresolvedSecretURI", err)
			}
			if len(rec.calls) != 0 {
				t.Errorf("Resolve calls = %v, want none for an unwritable reference", rec.calls)
			}
			if !slices.Equal(result.Unresolved, []string{tc.path}) {
				t.Errorf("Unresolved = %v, want [%s]", result.Unresolved, tc.path)
			}
			var unwritable *secret.UnwritableTargetError
			if len(result.Errors) != 1 || !errors.As(result.Errors[0], &unwritable) || unwritable.Path != tc.path {
				t.Errorf("Errors = %v, want one *UnwritableTargetError at %s", result.Errors, tc.path)
			}
			if result.Resolved != 0 {
				t.Errorf("Resolved = %d, want 0", result.Resolved)
			}
			if len(result.Outcomes) != 1 || result.Outcomes[0].State != secret.ReferenceFailed || !errors.As(result.Outcomes[0].Err, &unwritable) {
				t.Errorf("Outcomes = %+v, want one failed with *UnwritableTargetError", result.Outcomes)
			}
		})
	}

	t.Run("pointer in an any field", func(t *testing.T) {
		ref := vaultScheme + "via-pointer"
		cfg := &unwritableAnyEntryConfig{M: map[float64]unwritableAnyEntry{math.NaN(): {V: &ref}}}

		reg, rec := newRecordingVaultRegistry()
		result, err := secret.NewConfigProcessor(reg, secret.WithFailClosed()).Process(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Process err = %v, want nil", err)
		}
		if want := []string{vaultScheme + "via-pointer"}; !slices.Equal(rec.calls, want) {
			t.Errorf("Resolve calls = %v, want %v", rec.calls, want)
		}
		if result.Resolved != 1 || ref != vaultPlaintext {
			t.Errorf("Resolved = %d, *V = %q, want the pointer's target resolved", result.Resolved, ref)
		}
		if len(result.Errors) != 0 || len(result.Unresolved) != 0 {
			t.Errorf("Errors = %v, Unresolved = %v, want none", result.Errors, result.Unresolved)
		}
	})
}

// unwritableAnyMapConfig holds references boxed directly in the any values of
// a map, with no struct between the entry and the interface.
type unwritableAnyMapConfig struct {
	M map[float64]any
}

func TestConfigProcessor_WithFailClosed_RefusesUnwritableAnyMapValue(t *testing.T) {
	for _, tc := range []struct {
		name string
		v    any
		path string
	}{
		{"string reference in the entry", vaultScheme + "token", "M[NaN]"},
		{"struct holding a reference in the entry", unwritableAnyInner{Token: vaultScheme + "token"}, "M[NaN].Token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &unwritableAnyMapConfig{M: map[float64]any{math.NaN(): tc.v}}

			reg, rec := newRecordingVaultRegistry()
			result, err := secret.NewConfigProcessor(reg, secret.WithFailClosed()).Process(context.Background(), cfg)
			if !errors.Is(err, secret.ErrUnresolvedSecretURI) {
				t.Fatalf("Process err = %v, want ErrUnresolvedSecretURI", err)
			}
			if len(rec.calls) != 0 {
				t.Errorf("Resolve calls = %v, want none for an unwritable reference", rec.calls)
			}
			if !slices.Equal(result.Unresolved, []string{tc.path}) {
				t.Errorf("Unresolved = %v, want [%s]", result.Unresolved, tc.path)
			}
			var unwritable *secret.UnwritableTargetError
			if len(result.Errors) != 1 || !errors.As(result.Errors[0], &unwritable) || unwritable.Path != tc.path {
				t.Errorf("Errors = %v, want one *UnwritableTargetError at %s", result.Errors, tc.path)
			}
			if result.Resolved != 0 {
				t.Errorf("Resolved = %d, want 0", result.Resolved)
			}
			if len(result.Outcomes) != 1 || result.Outcomes[0].State != secret.ReferenceFailed || !errors.As(result.Outcomes[0].Err, &unwritable) {
				t.Errorf("Outcomes = %+v, want one failed with *UnwritableTargetError", result.Outcomes)
			}
		})
	}

	// Under a reflexive key the same values are skipped as before: the
	// dynamic value cannot be written, but the walk passes over it.
	for _, tc := range []struct {
		name string
		v    any
	}{
		{"string reference under a reflexive key", vaultScheme + "token"},
		{"struct holding a reference under a reflexive key", unwritableAnyInner{Token: vaultScheme + "token"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &unwritableAnyMapConfig{M: map[float64]any{1: tc.v}}

			result, err := secret.NewConfigProcessor(newVaultRegistry(), secret.WithFailClosed()).Process(context.Background(), cfg)
			if err != nil {
				t.Fatalf("Process err = %v, want nil", err)
			}
			if len(result.Errors) != 0 || len(result.Unresolved) != 0 || result.Resolved != 0 {
				t.Errorf("Errors = %v, Unresolved = %v, Resolved = %d, want none", result.Errors, result.Unresolved, result.Resolved)
			}
			if len(result.Outcomes) != 1 || result.Outcomes[0].State != secret.ReferenceSkipped {
				t.Errorf("Outcomes = %+v, want one skipped", result.Outcomes)
			}
			if cfg.M[1] != tc.v {
				t.Errorf("M[1] = %v, want %v unchanged", cfg.M[1], tc.v)
			}
		})
	}

	t.Run("pointer in the entry under a NaN key", func(t *testing.T) {
		ref := vaultScheme + "via-pointer"
		cfg := &unwritableAnyMapConfig{M: map[float64]any{math.NaN(): &ref}}

		reg, rec := newRecordingVaultRegistry()
		result, err := secret.NewConfigProcessor(reg, secret.WithFailClosed()).Process(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Process err = %v, want nil", err)
		}
		if want := []string{vaultScheme + "via-pointer"}; !slices.Equal(rec.calls, want) {
			t.Errorf("Resolve calls = %v, want %v", rec.calls, want)
		}
		if result.Resolved != 1 || ref != vaultPlaintext {
			t.Errorf("Resolved = %d, *M[NaN] = %q, want the pointer's target resolved", result.Resolved, ref)
		}
		if len(result.Errors) != 0 || len(result.Unresolved) != 0 {
			t.Errorf("Errors = %v, Unresolved = %v, want none", result.Errors, result.Unresolved)
		}
	})
}

// ---------- Process: map entry positions ----------

type equalPointerKey struct{ A string }

// TestConfigProcessor_PointerKeysToEqualStructsKeepPositions pins #2670 review
// finding 2: two distinct pointer keys to equal structs format alike, and
// still take positions by their identity, so the entry holding the reference
// is at the same position on every walk of a fresh map, whatever order the
// map iterates in.
func TestConfigProcessor_PointerKeysToEqualStructsKeepPositions(t *testing.T) {
	type config struct {
		M map[*equalPointerKey]string
	}
	k1, k2 := &equalPointerKey{A: "x"}, &equalPointerKey{A: "x"}
	want := "M[#0]"
	if reflect.ValueOf(k1).Pointer() > reflect.ValueOf(k2).Pointer() {
		want = "M[#1]"
	}
	proc := secret.NewConfigProcessor(newVaultRegistry(), secret.WithNoPlaintextStrings())
	for i := 0; i < 200; i++ {
		cfg := &config{M: map[*equalPointerKey]string{k1: vaultScheme + "k1", k2: "plain"}}
		result, err := proc.Process(context.Background(), cfg)
		if err != nil {
			t.Fatalf("Process: %v", err)
		}
		if len(result.Outcomes) != 1 || result.Outcomes[0].Path != want {
			t.Fatalf("walk %d: Outcomes = %+v, want the k1 entry at %s", i, result.Outcomes, want)
		}
	}
}

// recordingVaultResolver resolves as vaultResolver does and keeps a copy of
// every SecretValue it hands out. A copy shares the original's enclave, so
// after a walk the test can tell, for every enclave the walk created, whether
// it is still alive.
type recordingVaultResolver struct {
	vaultResolver
	issued []*secret.SecretValue
}

func (r *recordingVaultResolver) Resolve(ctx context.Context, raw string) (*secret.SecretValue, error) {
	sv, err := r.vaultResolver.Resolve(ctx, raw)
	if err == nil && sv != nil {
		snap := *sv
		r.issued = append(r.issued, &snap)
	}
	return sv, err
}

// resolveCallRecorder resolves as vaultResolver does and records the reference
// of every Resolve call, so a test can assert that the walk never fetched a
// reference it cannot write back: a fetch and discard would still reach the
// backend and its side effects.
type resolveCallRecorder struct {
	vaultResolver
	calls []string
}

func (r *resolveCallRecorder) Resolve(ctx context.Context, raw string) (*secret.SecretValue, error) {
	r.calls = append(r.calls, raw)
	return r.vaultResolver.Resolve(ctx, raw)
}

// newRecordingVaultRegistry returns a registry holding a single healthy
// resolveCallRecorder, and the recorder.
func newRecordingVaultRegistry() (*secret.ResolverRegistry, *resolveCallRecorder) {
	rec := &resolveCallRecorder{}
	reg := secret.NewResolverRegistry()
	reg.Register(rec)
	return reg, rec
}

// A map that holds itself reaches its own entries again from inside the walk
// of one of them. The protected entry sorts after the cyclic one, so every
// nested walk of the map resolves it before the enclosing walk reaches it. The
// enclosing walk must then read the value the nested walk stored, destroy that
// enclave and resolve its own; working on a copy of the value taken before the
// nested walk would overwrite the stored SecretValue and leave its enclave
// alive with nothing referring to it.
func TestConfigProcessor_CyclicMapDestroysEveryReplacedEnclave(t *testing.T) {
	m := map[string]any{"z-secret": secret.SecretValue{Raw: vaultScheme + "db-key"}}
	m["a-self"] = m
	cfg := &struct{ M map[string]any }{M: m}

	res := &recordingVaultResolver{}
	reg := secret.NewResolverRegistry()
	reg.Register(res)
	result, err := secret.NewConfigProcessor(reg).Process(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Process: %v", err)
	}
	if len(result.ProtectedUnresolved) != 0 {
		t.Fatalf("ProtectedUnresolved = %v, want none", result.ProtectedUnresolved)
	}
	if len(res.issued) < 2 {
		t.Fatalf("the walk resolved %d enclaves, want one per nested walk of the map", len(res.issued))
	}

	stored, ok := m["z-secret"].(secret.SecretValue)
	if !ok {
		t.Fatalf("m[z-secret] = %T, want secret.SecretValue", m["z-secret"])
	}
	defer stored.Clear()
	if stored.Raw != vaultScheme+"db-key" {
		t.Errorf("Raw = %q, want the reference kept", stored.Raw)
	}
	if got := plaintextOf(t, &stored); got != vaultPlaintext {
		t.Fatalf("map value plaintext = %q, want %q", got, vaultPlaintext)
	}

	// The map holds one live enclave, so every other enclave the walk created
	// must have been destroyed when the value holding it was replaced.
	alive := 0
	for _, sv := range res.issued {
		buf, err := sv.Open(t.Context())
		if err == nil && buf != nil {
			alive++
			buf.Destroy()
		}
	}
	if alive != 1 {
		t.Errorf("%d of the %d enclaves the walk created are alive, want only the one the map holds", alive, len(res.issued))
	}
}
