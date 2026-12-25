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

package config

import (
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// configRegistry builds the registry of Config, which fails on a field of
// Config with no scope and on a name Config declares twice.
func configRegistry(t *testing.T) []registryKey {
	t.Helper()
	keys, err := buildRegistry(reflect.TypeOf(Config{}))
	if err != nil {
		t.Fatalf("buildRegistry(Config): %v", err)
	}
	return keys
}

// TestRegistry_ConfigTagsEveryKey: every key of Config writes its apply tag
// out, and none is live before its owner writes a handler.
func TestRegistry_ConfigTagsEveryKey(t *testing.T) {
	for _, key := range configRegistry(t) {
		if key.apply != applyRestart {
			t.Errorf("%s: apply = %q, want restart", key.name, key.apply)
		}
		path := strings.Split(key.name, ".")
		typ := reflect.TypeOf(Config{})
		for i, part := range path {
			f := structYAMLFields(typ)[part]
			typ = indirectType(f.Type)
			if _, ok := f.Tag.Lookup(applyTag); i == len(path)-1 && !ok {
				t.Errorf("%s: no apply tag", key.name)
			}
		}
	}
}

// schemaLeaves returns every key validateKnownFields accepts under t: the
// fields it resolves names against, down to where it stops at a scalar, a map
// or a list.
func schemaLeaves(t reflect.Type, path string) []string {
	var names []string
	for name, f := range structYAMLFields(t) {
		if ft := indirectType(f.Type); ft.Kind() == reflect.Struct {
			names = append(names, schemaLeaves(ft, joinField(path, name))...)
			continue
		}
		names = append(names, joinField(path, name))
	}
	return names
}

// nestedYAML returns a document that gives the dotted key name a null value.
func nestedYAML(t *testing.T, name string) []byte {
	t.Helper()
	var doc any
	parts := strings.Split(name, ".")
	for _, part := range slices.Backward(parts) {
		doc = map[string]any{part: doc}
	}
	data, err := gocodecyaml.New[any]().Marshal(doc)
	if err != nil {
		t.Fatalf("marshal %s: %v", name, err)
	}
	return data
}

// TestRegistry_AgreesWithValidateKnownFields: the registry holds exactly the
// keys a configuration file may name.
func TestRegistry_AgreesWithValidateKnownFields(t *testing.T) {
	var got []string
	for _, key := range configRegistry(t) {
		got = append(got, key.name)
		if err := validateKnownFields("test.yaml", nestedYAML(t, key.name)); err != nil {
			t.Errorf("registry key %s is refused in a file: %v", key.name, err)
		}
		var unknown *UnknownFieldError
		if err := validateKnownFields("test.yaml", nestedYAML(t, key.name+"_x")); !errors.As(err, &unknown) {
			t.Errorf("%s_x is no registry key but a file may name it: %v", key.name, err)
		}
	}
	want := schemaLeaves(reflect.TypeOf(Config{}), "")
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Errorf("registry keys = %v\nfile keys = %v", got, want)
	}
}

// resolvedDefaults returns what this package's resolvers give each key that
// DefaultConfig leaves zero. A duration stands for the string that parses to it.
func resolvedDefaults(t *testing.T) map[string]any {
	t.Helper()
	must := func(d time.Duration, err error) time.Duration {
		t.Helper()
		if err != nil {
			t.Fatalf("resolve an unset key: %v", err)
		}
		return d
	}
	var c Config
	mode, err := ParseRegistrationMode(c.Auth.RegistrationMode)
	if err != nil {
		t.Fatalf("ParseRegistrationMode: %v", err)
	}
	return map[string]any{
		"observability.slow_sync_threshold":                       DefaultSlowSyncThreshold,
		"replica_forwarding.enabled":                              BoolPtr(c.ReplicaForwarding.On()),
		"replica_forwarding.timeout":                              DefaultReplicaForwardingTimeout,
		"lease.checkpoint_interval":                               must(parseDuration(DefaultLeaseCheckpointIntervalString)),
		"lease.failover_grace":                                    must(parseDuration(DefaultLeaseFailoverGraceString)),
		"auth.invitation_ttl":                                     must(parseDuration(DefaultInvitationTTLString)),
		"auth.pending_user_sweep_interval":                        must(ParsePendingUserSweepInterval(c.Auth.PendingUserSweepInterval)),
		"auth.registration_mode":                                  mode,
		"auth.cluster_trust_domain":                               c.Auth.EffectiveClusterTrustDomain(),
		"auth.invitation_redeem_limit.per_source.rate_per_second": DefaultRedeemPerSource.RatePerSecond,
		"auth.invitation_redeem_limit.per_source.burst":           DefaultRedeemPerSource.Burst,
		"auth.invitation_redeem_limit.per_tenant.rate_per_second": DefaultRedeemPerTenant.RatePerSecond,
		"auth.invitation_redeem_limit.per_tenant.burst":           DefaultRedeemPerTenant.Burst,
		"seal.cluster_lease":                                      must(parseDuration(DefaultClusterLeaseString)),
		"seal.cluster_poll_interval":                              must(parseDuration(DefaultClusterPollIntervalString)),
		"seal.cluster_ack_timeout":                                must(parseDuration(DefaultClusterAckTimeoutString)),
	}
}

// resolvedByOthers are the keys DefaultConfig leaves zero whose default another
// package resolves. TestConfigDefaults_MatchTheNode of cmd/qrdbd and the
// TestDeclaredDefault tests of pkg/server/lifecycle hold each to that package.
var resolvedByOthers = []string{
	"mode",
	"raft.lease_read", "raft.check_quorum", "raft.sm_storage",
	"storage.max_open_homes", "storage.objstore.provider",
	"mvcc.enabled", "watch.enabled", "lease.enabled",
	"discovery.multicast_group", "discovery.dns_service", "discovery.dns_proto", "discovery.min_peers",
	"auth.audit_failure_policy", "auth.mtls_binding_policy",
	"bootstrap.join_approval_poll_interval", "cluster_join.listen_port",
	"database_defaults.replicas", "database_defaults.raft.cluster_mode", "database_defaults.raft.state_storage",
}

// TestRegistry_DefaultsMatchDefaultConfig: a key's default tag is the value
// DefaultConfig gives it, or, where that is zero, the value the key's resolver
// gives it. A key with neither has a zero default.
func TestRegistry_DefaultsMatchDefaultConfig(t *testing.T) {
	resolved := resolvedDefaults(t)
	for _, key := range configRegistry(t) {
		v := reflect.ValueOf(DefaultConfig()).Elem()
		want := reflect.Zero(key.typ).Interface()
		parts := strings.Split(key.name, ".")
		for i, part := range parts {
			v = v.FieldByIndex(structYAMLFields(v.Type())[part].Index)
			if i == len(parts)-1 {
				want = v.Interface()
				break
			}
			if v.Kind() == reflect.Pointer {
				if v.IsNil() {
					break
				}
				v = v.Elem()
			}
		}
		got := key.defaultValue
		if reflect.ValueOf(want).IsZero() {
			if slices.Contains(resolvedByOthers, key.name) {
				if reflect.ValueOf(got).IsZero() {
					t.Errorf("%s: no default declared", key.name)
				}
				continue
			}
			if r, ok := resolved[key.name]; ok {
				want = r
				delete(resolved, key.name)
			}
			if _, ok := want.(time.Duration); ok && key.typ.Kind() == reflect.String {
				d, err := parseDuration(got.(string))
				if err != nil {
					t.Errorf("%s: default %q: %v", key.name, got, err)
				}
				got = d
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: default tag gives %#v, the node uses %#v", key.name, key.defaultValue, want)
		}
	}
	for name := range resolved {
		t.Errorf("%s: resolved here, but no such key is left zero by DefaultConfig", name)
	}
}

// TestRegistry_EmptyDurationIsTheDefault: a duration key that DefaultConfig sets
// resolves to its declared default when a file gives it an empty value.
func TestRegistry_EmptyDurationIsTheDefault(t *testing.T) {
	keys := configRegistry(t)
	for name, resolve := range map[string]func() (time.Duration, error){
		"auth.revocation_cache_ttl":             AuthConfig{}.RevocationCacheTTLDuration,
		"seal.share_ttl":                        SealConfig{}.ShareTTLDuration,
		"seal.credential_rotation_check_period": SealConfig{}.CredentialRotationCheckPeriodDuration,
		"tenant.quota_reconcile_interval":       TenantConfig{}.QuotaReconcileIntervalDuration,
	} {
		i := slices.IndexFunc(keys, func(k registryKey) bool { return k.name == name })
		if i < 0 {
			t.Errorf("no key %s", name)
			continue
		}
		want, err := parseDuration(keys[i].defaultValue.(string))
		if err != nil {
			t.Errorf("%s: default %q: %v", name, keys[i].defaultValue, err)
			continue
		}
		if got, err := resolve(); err != nil || got != want {
			t.Errorf("%s: an empty value gives (%s, %v), the key declares %s", name, got, err, want)
		}
	}
}

// TestParsePendingUserSweepInterval: "off" disables the sweep, and only a
// positive duration is accepted otherwise.
func TestParsePendingUserSweepInterval(t *testing.T) {
	for in, want := range map[string]time.Duration{"off": -1, " 30s ": 30 * time.Second} {
		if got, err := ParsePendingUserSweepInterval(in); err != nil || got != want {
			t.Errorf("ParsePendingUserSweepInterval(%q) = (%s, %v), want %s", in, got, err, want)
		}
	}
	for _, in := range []string{"soon", "0s", "-1m"} {
		if got, err := ParsePendingUserSweepInterval(in); err == nil {
			t.Errorf("ParsePendingUserSweepInterval(%q) = %s, want an error", in, got)
		}
	}
}

// TestRegistry_ClusterModeName pins the snake case name of the cluster mode.
func TestRegistry_ClusterModeName(t *testing.T) {
	if !slices.ContainsFunc(configRegistry(t), func(k registryKey) bool {
		return k.name == "database_defaults.raft.cluster_mode"
	}) {
		t.Error("no key database_defaults.raft.cluster_mode")
	}
}

// TestRegistry_RenamedKeys: a former name leads to a scalar key that exists.
func TestRegistry_RenamedKeys(t *testing.T) {
	keys := configRegistry(t)
	for former, present := range renamedKeys {
		i := slices.IndexFunc(keys, func(k registryKey) bool { return k.name == present })
		if i < 0 {
			t.Errorf("%s leads to %s, which is no key", former, present)
			continue
		}
		if kind := indirectType(keys[i].typ).Kind(); kind == reflect.Slice || kind == reflect.Map {
			t.Errorf("%s holds a %s: its former name is not checked below", present, kind)
		}
	}
}

// TestRegistry_ConfigScopes pins the scopes the design names.
func TestRegistry_ConfigScopes(t *testing.T) {
	scopes := map[string]keyScope{}
	for _, key := range configRegistry(t) {
		scopes[key.name] = key.scope
		section, _, _ := strings.Cut(key.name, ".")
		switch section {
		case "server", "protocols", "raft", "storage", "tls", "mtls", "unix", "mcp",
			"discovery", "bootstrap", "cluster_join":
			if key.scope != scopeNode {
				t.Errorf("%s: scope = %s, want node: it is needed before the system store opens", key.name, key.scope)
			}
		}
	}
	for name, want := range map[string]keyScope{
		"seal.enabled":                        scopeNode,
		"seal.strategy":                       scopeNode,
		"auth.separation_of_duties":           scopeCluster,
		"tenant.isolation_policy":             scopeCluster,
		"tenant.default_quotas.max_databases": scopeCluster,
		// The sealed-window server reads these before the system store opens.
		"seal.credential_rotation_check_period": scopeNode,
		"tenant.signed_init_ttl":                scopeNode,
		// An element holds an inline API key, and no cluster key holds a secret.
		"embedding.providers": scopeNode,
	} {
		if got := scopes[name]; got != want {
			t.Errorf("%s: scope = %q, want %q", name, got, want)
		}
	}
}

type registryInlined struct {
	Shared string `yaml:"shared" scope:"node"`
}

type registryRate struct {
	Rate int           `yaml:"rate" default:"1" scope:"node"`
	Wait time.Duration `yaml:"wait" scope:"node"`
}

type registryRecursive struct {
	Name string             `yaml:"name" scope:"node"`
	Next *registryRecursive `yaml:"next"`
}

// TestBuildRegistry_Refuses: each wrong declaration is refused, naming its key.
func TestBuildRegistry_Refuses(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema any
		key    string
		reason string
	}{
		{"no scope", struct {
			A string `yaml:"a"`
		}{}, "a", "no scope tag"},
		{"no scope in a section", struct {
			S struct {
				A string `yaml:"a" apply:"restart"`
			} `yaml:"s"`
		}{}, "s.a", "no scope tag"},
		{"no scope on a list", struct {
			L []registryInlined `yaml:"l"`
		}{}, "l", "no scope tag"},
		{"unknown scope", struct {
			A string `yaml:"a" scope:"tenant"`
		}{}, "a", `scope "tenant"`},
		{"unknown apply", struct {
			A string `yaml:"a" scope:"node" apply:"later"`
		}{}, "a", `apply "later"`},
		{"default of another type", struct {
			A int `yaml:"a" default:"many" scope:"node"`
		}{}, "a", "default does not decode"},
		{"declared twice through an inlined struct", struct {
			Shared string          `yaml:"shared" scope:"node"`
			Inline registryInlined `yaml:",inline"`
		}{}, "shared", "declared twice"},
		{"one struct inlined twice", struct {
			One registryInlined `yaml:",inline"`
			Two registryInlined `yaml:",inline"`
		}{}, "shared", "declared twice"},
		{"declared twice in another case", struct {
			A string `yaml:"max_size" scope:"node"`
			B string `yaml:"Max_Size" scope:"node"`
		}{}, "Max_Size", "declared twice"},
		{"declared twice through a dotted name", struct {
			S registryInlined `yaml:"s"`
			A string          `yaml:"s.shared" scope:"node"`
		}{}, "s.shared", "declared twice"},
		{"declared twice in a list element", struct {
			L []struct {
				One registryInlined `yaml:",inline"`
				Two registryInlined `yaml:",inline"`
			} `yaml:"l" scope:"node"`
		}{}, "l[].shared", "declared twice"},
		{"scope on a section", struct {
			S registryInlined `yaml:"s" scope:"node"`
		}{}, "s", "a section carries no scope tag"},
		{"name not in snake case", struct {
			A string `yaml:"maxSize" scope:"node"`
		}{}, "maxSize", "not snake case"},
		{"name of a list element not in snake case", struct {
			L []struct {
				A string `yaml:"maxSize"`
			} `yaml:"l" scope:"node"`
		}{}, "l[].maxSize", "not snake case"},
		{"section default names no key", struct {
			S registryInlined `yaml:"s" default:"{other: x}"`
		}{}, "s.other", "names no key"},
		{"section default is no map", struct {
			S registryInlined `yaml:"s" default:"x"`
		}{}, "s", "default does not decode"},
		{"section default of another type", struct {
			S registryInlined `yaml:"s" default:"{shared: [x]}"`
		}{}, "s.shared", "default does not decode"},
		{"section with no key", struct {
			At time.Time `yaml:"at" default:"2026-01-01"`
		}{}, "at", "section declares no key"},
		{"recursive section", registryRecursive{}, "next", "section contains itself"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys, err := buildRegistry(reflect.TypeOf(tc.schema))
			if keys != nil {
				t.Errorf("keys = %v, want none", keys)
			}
			if !hasRegistryError(err, tc.key, tc.reason) {
				t.Errorf("err = %v, want key %q refused with %q", err, tc.key, tc.reason)
			}
		})
	}
}

// hasRegistryError reports whether err joins a registryError for key whose
// reason holds reason.
func hasRegistryError(err error, key, reason string) bool {
	joined, ok := err.(interface{ Unwrap() []error })
	if !ok {
		return false
	}
	return slices.ContainsFunc(joined.Unwrap(), func(err error) bool {
		var re *registryError
		return errors.As(err, &re) && re.key == key && strings.Contains(re.Error(), reason)
	})
}

// TestBuildRegistry_ReportsEveryError: one run names every wrong field.
func TestBuildRegistry_ReportsEveryError(t *testing.T) {
	_, err := buildRegistry(reflect.TypeOf(struct {
		A string `yaml:"a"`
		B int    `yaml:"b" default:"many" scope:"node"`
	}{}))
	if !hasRegistryError(err, "a", "no scope tag") || !hasRegistryError(err, "b", "default does not decode") {
		t.Errorf("err = %v, want both a and b refused", err)
	}
}

// TestRegistryError_Unwrap: the decode error behind a refused default stays
// reachable.
func TestRegistryError_Unwrap(t *testing.T) {
	_, err := buildRegistry(reflect.TypeOf(struct {
		B int `yaml:"b" default:"many" scope:"node"`
	}{}))
	var re *registryError
	if !errors.As(err, &re) || re.Unwrap() == nil {
		t.Errorf("err = %v, want a registryError wrapping the decode error", err)
	}
}

// TestBuildRegistry_ReadsTags: name, type, default, scope and apply come from
// the field, a missing apply tag means restart, and a section's default takes
// the place of its keys' own at that section only.
func TestBuildRegistry_ReadsTags(t *testing.T) {
	type element struct {
		Name string `yaml:"name"`
	}
	keys, err := buildRegistry(reflect.TypeOf(struct {
		S *struct {
			On *bool `yaml:"on" default:"true" scope:"cluster" apply:"live"`
		} `yaml:"s"`
		Wait time.Duration `yaml:"wait" default:"3s" scope:"node"`
		List []element     `yaml:"list" default:"[{name: x}]" scope:"node"`
		One  registryRate  `yaml:"one" default:"{rate: 2, wait: 4s}"`
		Two  registryRate  `yaml:"two"`
		Out  string        `yaml:"-"`
	}{}))
	if err != nil {
		t.Fatalf("buildRegistry: %v", err)
	}
	want := []registryKey{
		{"s.on", reflect.TypeFor[*bool](), BoolPtr(true), scopeCluster, applyLive},
		{"wait", reflect.TypeFor[time.Duration](), 3 * time.Second, scopeNode, applyRestart},
		{"list", reflect.TypeFor[[]element](), []element{{Name: "x"}}, scopeNode, applyRestart},
		{"one.rate", reflect.TypeFor[int](), 2, scopeNode, applyRestart},
		{"one.wait", reflect.TypeFor[time.Duration](), 4 * time.Second, scopeNode, applyRestart},
		{"two.rate", reflect.TypeFor[int](), 1, scopeNode, applyRestart},
		{"two.wait", reflect.TypeFor[time.Duration](), time.Duration(0), scopeNode, applyRestart},
	}
	if !reflect.DeepEqual(keys, want) {
		t.Errorf("keys = %+v, want %+v", keys, want)
	}
}
