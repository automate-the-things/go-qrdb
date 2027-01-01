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

package config

import (
	"reflect"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// unknownFields decodes data against the Config schema and returns an
// UnknownFieldError for every key the schema does not recognize, naming the
// key's full path and the line it appeared on in file. It is a pre-pass over
// Load's own Viper-based merge:
// Viper's mapstructure decode step silently drops a key that matches no
// struct field, which is how a stale or misspelled key (go-qrdb's own
// motivating case was the documented-but-wrong "databases[].protocol.etcd")
// is accepted and then quietly has no effect. This walks the raw YAML
// document tree against the Config struct's own "yaml" tags, so the known-key
// set is always exactly what Load actually decodes into — never a second,
// separately maintained list that could drift from it.
//
// A build-tag-gated feature's key (e.g. "protocols.mysql" on a binary built
// without qrdb_mysql) is still a KNOWN field here: pkg/config declares every
// field unconditionally regardless of build tags, and the capability gate
// that refuses an unbuilt feature is the separate, deliberately
// build-independent Config.ValidateCapabilities.
func unknownFields(path string, data []byte) ([]error, error) {
	var root yaml.Node
	if err := yaml.Unmarshal(data, &root); err != nil {
		return nil, &LoadError{Path: path, Err: err}
	}
	if len(root.Content) == 0 {
		// An empty file. Nothing to check; Load proceeds on defaults alone.
		return nil, nil
	}
	var errs errorList
	checkNode(root.Content[0], reflect.TypeOf(Config{}), "", path, &errs)
	return errs, nil
}

// unknownValueFields returns every unknown key inside text, the YAML value
// that source gives for key, whose type is t. Empty text is an error.
func unknownValueFields(text string, t reflect.Type, key, source string) (errorList, error) {
	var root yaml.Node
	if err := yaml.Unmarshal([]byte(text), &root); err != nil {
		return nil, err
	}
	if len(root.Content) == 0 {
		return nil, &ValidationError{Field: key, Reason: source + " holds no value"}
	}
	var errs errorList
	checkNode(root.Content[0], t, key, source, &errs)
	return errs, nil
}

// flowYAML writes a list or a map as YAML on one line, and is empty for a
// value that does not encode.
func flowYAML(value any) string {
	var node yaml.Node
	if err := node.Encode(value); err != nil {
		return ""
	}
	node.Style = yaml.FlowStyle
	text, err := yaml.Marshal(&node)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(text))
}

// checkNode validates node against the schema described by t, recursing into
// struct fields and slice elements. Maps are deliberately left unchecked:
// every map-typed field in Config (e.g. ObjstoreConfig.Settings) is an
// intentionally open, provider-defined bag whose keys are not part of this
// schema.
//
// node is resolved through any YAML alias first (e.g. "tls: *common_tls"),
// so a typo inside an aliased block is still caught rather than skipped
// because the node's own Kind looked like a plain alias rather than a
// mapping or sequence.
func checkNode(node *yaml.Node, t reflect.Type, path, file string, errs *errorList) {
	node = resolveAlias(node)
	if node == nil {
		return
	}
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Struct:
		checkStructNode(node, t, path, file, errs)
	case reflect.Slice, reflect.Array:
		checkSliceNode(node, t.Elem(), path, file, errs)
	default:
		// Scalars, maps and everything else carry no further schema of their
		// own to check against; a type mismatch here is Viper/mapstructure's
		// concern, not an unknown-key concern.
	}
}

// resolveAlias follows node through any chain of YAML aliases (an alias may
// itself point at another alias) and returns the node it ultimately
// resolves to, or the node itself when it is not an alias. It returns nil
// rather than hang when the chain cycles back on itself -- not reachable
// through ordinary YAML text (an alias can only name an anchor that
// appears earlier in the document), but a defensive floor under anything
// that constructs a *yaml.Node graph by hand.
func resolveAlias(node *yaml.Node) *yaml.Node {
	if node == nil {
		return nil
	}
	seen := make(map[*yaml.Node]bool)
	for node != nil && node.Kind == yaml.AliasNode {
		if seen[node] {
			return nil
		}
		seen[node] = true
		node = node.Alias
	}
	return node
}

// mergeKeyTag is the YAML type yaml.v3 assigns to the "<<" mapping key
// (the language-independent merge-key type, tag:yaml.org,2002:merge).
const mergeKeyTag = "!!merge"

// isMergeKey reports whether keyNode is a YAML merge key ("<<"). Checking
// the resolved tag rather than the literal text handles a merge key
// written with an explicit "!!merge" tag of its own; checking the text
// too covers a node tree built by hand without going through the YAML
// resolver.
func isMergeKey(keyNode *yaml.Node) bool {
	return keyNode.Tag == mergeKeyTag || keyNode.Value == "<<"
}

// checkStructNode adds to errs every key under node that does not name a
// field of struct type t.
//
// A "<<" merge key ("<<: *defaults" or "<<: [*a, *b]") is standard YAML
// that both yaml.v3 and Viper honour: its value is merged into the SAME
// mapping, at the SAME level, as every sibling key, so the mapping(s) it
// names are validated against this same (t, path) rather than treated as
// an unknown key or a nested field.
func checkStructNode(node *yaml.Node, t reflect.Type, path, file string, errs *errorList) {
	if node.Kind != yaml.MappingNode {
		// Not a mapping (null, a scalar where a section was expected, ...).
		// That is a type mismatch Validate/mapstructure will report; it is
		// not an unknown key.
		return
	}
	fields := structYAMLFields(t)
	for i := 0; i+1 < len(node.Content); i += 2 {
		keyNode := node.Content[i]
		valNode := node.Content[i+1]
		if isMergeKey(keyNode) {
			checkMergeValue(valNode, t, path, file, errs)
			continue
		}
		field, ok := fields[keyNode.Value]
		if !ok {
			errs.add(&UnknownFieldError{File: file, Path: joinField(path, keyNode.Value), Line: keyNode.Line})
			continue
		}
		checkNode(valNode, field.Type, joinField(path, keyNode.Value), file, errs)
	}
}

// checkMergeValue validates the value of a "<<" merge key: either a single
// mapping ("<<: *defaults") or a sequence of mappings ("<<: [*a, *b]"),
// each resolved through any alias first. Every merged-in mapping is
// checked against the same struct type and path as the mapping it merges
// into -- that is what "merge" means in YAML, so a typo inside it is
// exactly as much an unknown key as a typo written directly.
func checkMergeValue(node *yaml.Node, t reflect.Type, path, file string, errs *errorList) {
	node = resolveAlias(node)
	if node == nil {
		return
	}
	switch node.Kind {
	case yaml.MappingNode:
		checkStructNode(node, t, path, file, errs)
	case yaml.SequenceNode:
		for _, elem := range node.Content {
			elem = resolveAlias(elem)
			if elem == nil {
				continue
			}
			if elem.Kind != yaml.MappingNode {
				continue
			}
			checkStructNode(elem, t, path, file, errs)
		}
	}
}

// checkSliceNode validates every element of a YAML sequence node against
// elemType, naming the element's index in the path (e.g. "databases[2]").
func checkSliceNode(node *yaml.Node, elemType reflect.Type, path, file string, errs *errorList) {
	if node.Kind != yaml.SequenceNode {
		return
	}
	for i, elem := range node.Content {
		checkNode(elem, elemType, path+"["+strconv.Itoa(i)+"]", file, errs)
	}
}

// joinField appends a field name to a dotted path, e.g.
// joinField("databases[2]", "protocol") == "databases[2].protocol".
func joinField(parent, key string) string {
	if parent == "" {
		return key
	}
	return parent + "." + key
}

// structYAMLFields returns t's own and inlined fields keyed by the name
// they decode from -- the same names Viper's mapstructure decode step
// (TagName: "yaml") resolves against, so this is exactly the known-key set
// Load actually honors.
//
// Config has no inline or anonymous-embedded field today, but a future one
// would otherwise make every one of its promoted fields read as "unknown":
// an inlined struct's keys live at the SAME level as its parent's, exactly
// like a "<<" merge's do, so they are flattened into the same map rather
// than nested under the embedding field's own name. visited guards against
// an embedding cycle between struct types (never legitimate Go, but cheap
// to make non-fatal rather than infinite).
func structYAMLFields(t reflect.Type) map[string]reflect.StructField {
	fields := make(map[string]reflect.StructField, t.NumField())
	addYAMLFields(t, func(name string, f reflect.StructField) { fields[name] = f }, map[reflect.Type]bool{})
	return fields
}

// addYAMLFields calls add with each of t's fields, in declaration order and
// under its YAML name, recursing into any inline or anonymous-embedded struct
// field so its keys land at the same level as everything else here. A name
// declared twice is passed twice: unknownFields only needs the set,
// buildRegistry refuses the second. visited holds the types being inlined
// around t, not every type seen, so one type inlined twice is passed twice.
func addYAMLFields(t reflect.Type, add func(name string, f reflect.StructField), visited map[reflect.Type]bool) {
	if visited[t] {
		return
	}
	visited[t] = true
	defer delete(visited, t)
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.PkgPath != "" {
			// Unexported; not decodable and not a valid YAML key for this
			// struct.
			continue
		}
		name, inline, ok := yamlFieldName(f)
		if !ok {
			continue
		}
		if inline {
			ft := f.Type
			for ft.Kind() == reflect.Pointer {
				ft = ft.Elem()
			}
			if ft.Kind() == reflect.Struct {
				addYAMLFields(ft, add, visited)
			}
			continue
		}
		add(name, f)
	}
}

// yamlFieldName returns the YAML key f decodes from, whether f is inlined
// into its parent rather than decoding under a key of its own, and whether
// f participates in YAML decoding at all ("yaml:\"-\"" opts out).
//
// Mirrors yaml.v3's own field rules: an explicit ",inline" option inlines
// a struct or map field; an anonymous (embedded) field inlines the same
// way UNLESS its tag gives it an explicit name, in which case it decodes
// under that name like any other field rather than being promoted.
func yamlFieldName(f reflect.StructField) (name string, inline bool, ok bool) {
	tag, has := f.Tag.Lookup("yaml")
	if !has {
		if f.Anonymous {
			return "", true, true
		}
		return strings.ToLower(f.Name), false, true
	}
	if tag == "-" {
		// The exact, comma-less tag "-" opts out; "-," names the field "-"
		// literally and falls through to the general case below like any
		// other name, matching yaml.v3's own distinction.
		return "", false, false
	}
	parts := strings.Split(tag, ",")
	name = parts[0]
	for _, opt := range parts[1:] {
		if opt == "inline" {
			return "", true, true
		}
	}
	if name == "" {
		if f.Anonymous {
			return "", true, true
		}
		name = strings.ToLower(f.Name)
	}
	return name, false, true
}
