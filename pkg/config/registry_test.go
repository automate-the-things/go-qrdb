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

// TestRegistry_DefaultsMatchDefaultConfig: a key's default tag is the value
// DefaultConfig gives it, and a key without one has a zero default.
func TestRegistry_DefaultsMatchDefaultConfig(t *testing.T) {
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
		if !reflect.DeepEqual(key.defaultValue, want) {
			t.Errorf("%s: default tag gives %#v, DefaultConfig gives %#v", key.name, key.defaultValue, want)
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
// the field, and a missing apply tag means restart.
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
		Out  string        `yaml:"-"`
	}{}))
	if err != nil {
		t.Fatalf("buildRegistry: %v", err)
	}
	want := []registryKey{
		{"s.on", reflect.TypeFor[*bool](), BoolPtr(true), scopeCluster, applyLive},
		{"wait", reflect.TypeFor[time.Duration](), 3 * time.Second, scopeNode, applyRestart},
		{"list", reflect.TypeFor[[]element](), []element{{Name: "x"}}, scopeNode, applyRestart},
	}
	if !reflect.DeepEqual(keys, want) {
		t.Errorf("keys = %+v, want %+v", keys, want)
	}
}
