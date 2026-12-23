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
	"fmt"
	"reflect"
	"strings"

	gocodecyaml "github.com/jeremyhahn/go-codec/pkg/yaml"
)

// The struct tags that, beside "yaml", declare a configuration key.
const (
	defaultTag = "default"
	scopeTag   = "scope"
	applyTag   = "apply"
)

// keyScope says whose value a key holds.
type keyScope string

const (
	// scopeNode is a key each node reads from its own file, environment and
	// flags on every start.
	scopeNode keyScope = "node"
	// scopeCluster is a key with one value for the whole deployment.
	scopeCluster keyScope = "cluster"
)

// keyApply says when a changed value takes effect.
type keyApply string

const (
	// applyRestart takes effect at a node's next start.
	applyRestart keyApply = "restart"
	// applyLive takes effect on every node when the change commits.
	applyLive keyApply = "live"
)

// registryKey is one configuration key, as its struct field declares it.
type registryKey struct {
	// name is the key's full dotted path, e.g. "raft.data_dir".
	name string
	// typ is the field's own type.
	typ reflect.Type
	// defaultValue is a typ: the default tag's value, or typ's zero value for
	// a field without one.
	defaultValue any
	scope        keyScope
	apply        keyApply
}

// registryError is a field that does not declare its key correctly.
type registryError struct {
	key    string
	reason string
	err    error
}

func (e *registryError) Error() string {
	msg := fmt.Sprintf("config: key %q: %s", e.key, e.reason)
	if e.err != nil {
		msg += ": " + e.err.Error()
	}
	return msg
}

func (e *registryError) Unwrap() error { return e.err }

// buildRegistry returns every key struct type t declares, in declaration
// order, or an error joining a registryError for each wrong declaration.
//
// It walks the same fields under the same names as validateKnownFields. A
// struct field is a section: its own fields are the keys and it carries no key
// tag itself. Every other field is one key, a list or a map included: the
// fields of a list's elements are part of that key's value, so they need no
// scope, but a name declared twice among them is refused all the same.
func buildRegistry(t reflect.Type) ([]registryKey, error) {
	b := registryBuilder{seen: map[string]bool{}, open: map[reflect.Type]bool{}}
	b.addSection(t, "", false)
	if len(b.errs) > 0 {
		return nil, errors.Join(b.errs...)
	}
	return b.keys, nil
}

// registryBuilder is the state of one buildRegistry walk.
type registryBuilder struct {
	keys []registryKey
	errs []error
	// seen holds every name declared so far, lower-cased: the loader does not
	// tell names apart by case.
	seen map[string]bool
	// open holds the struct types the walk is inside of.
	open map[reflect.Type]bool
}

func (b *registryBuilder) refuse(key, reason string, err error) {
	b.errs = append(b.errs, &registryError{key: key, reason: reason, err: err})
}

// addSection adds the fields of struct type t, declared under path. inList is
// true for the element type of a list, whose fields are not keys.
func (b *registryBuilder) addSection(t reflect.Type, path string, inList bool) {
	if b.open[t] {
		b.refuse(path, "section contains itself", nil)
		return
	}
	b.open[t] = true
	defer delete(b.open, t)

	empty := true
	addYAMLFields(t, func(name string, f reflect.StructField) {
		empty = false
		b.addField(f, joinField(path, name), inList)
	}, map[reflect.Type]bool{})
	if empty {
		b.refuse(path, "section declares no key", nil)
	}
}

// addField adds the key, or the section of keys, that f declares as name.
func (b *registryBuilder) addField(f reflect.StructField, name string, inList bool) {
	folded := strings.ToLower(name)
	if b.seen[folded] {
		b.refuse(name, "declared twice", nil)
		return
	}
	b.seen[folded] = true

	t := indirectType(f.Type)
	if t.Kind() == reflect.Struct {
		if !inList {
			b.refuseSectionTags(f, name)
		}
		b.addSection(t, name, inList)
		return
	}
	if !inList {
		b.addKey(f, name)
	}
	for t.Kind() == reflect.Slice || t.Kind() == reflect.Array {
		t = indirectType(t.Elem())
	}
	if t.Kind() == reflect.Struct {
		b.addSection(t, name+"[]", true)
	}
}

// refuseSectionTags refuses a key tag on a section, where it would have no
// effect on the keys below it.
func (b *registryBuilder) refuseSectionTags(f reflect.StructField, name string) {
	for _, tag := range []string{defaultTag, scopeTag, applyTag} {
		if _, ok := f.Tag.Lookup(tag); ok {
			b.refuse(name, "a section carries no "+tag+" tag: tag each key in it", nil)
		}
	}
}

// addKey adds the one key f declares as name.
func (b *registryBuilder) addKey(f reflect.StructField, name string) {
	key := registryKey{
		name:  name,
		typ:   f.Type,
		scope: keyScope(f.Tag.Get(scopeTag)),
		apply: keyApply(f.Tag.Get(applyTag)),
	}
	switch key.scope {
	case scopeNode, scopeCluster:
	case "":
		b.refuse(name, "no scope tag: want node or cluster", nil)
	default:
		b.refuse(name, fmt.Sprintf("scope %q: want node or cluster", key.scope), nil)
	}
	switch key.apply {
	case applyRestart, applyLive:
	case "":
		key.apply = applyRestart
	default:
		b.refuse(name, fmt.Sprintf("apply %q: want restart or live", key.apply), nil)
	}
	// The default is written as it would be in the YAML file.
	value := reflect.New(f.Type)
	target := yamlTarget{ptr: value.Interface()}
	if err := gocodecyaml.New[yamlTarget]().Unmarshal([]byte(f.Tag.Get(defaultTag)), &target); err != nil {
		b.refuse(name, "default does not decode", err)
	}
	key.defaultValue = value.Elem().Interface()
	b.keys = append(b.keys, key)
}

// yamlTarget decodes a YAML document into the value ptr points to, whose type
// is only known at run time.
type yamlTarget struct{ ptr any }

// UnmarshalYAML implements the YAML decoder's hook.
func (d *yamlTarget) UnmarshalYAML(decode func(any) error) error { return decode(d.ptr) }

// indirectType returns the type t points to, or t when it is no pointer.
func indirectType(t reflect.Type) reflect.Type {
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	return t
}
