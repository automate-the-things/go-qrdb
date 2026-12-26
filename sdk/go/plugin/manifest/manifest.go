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

// Package manifest reads and checks plugin.yaml, the document a plugin
// describes itself with. The published form of the document is the JSON Schema
// in plugin.schema.json, which Schema returns; Parse and Validate apply that
// schema and the rules between fields that a JSON Schema cannot state.
package manifest

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"slices"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
	"gopkg.in/yaml.v3"
)

// FileName is the name of the manifest in a plugin's package.
const FileName = "plugin.yaml"

// APIVersion is the only apiVersion this package reads.
const APIVersion = "plugin.v1"

//go:embed plugin.schema.json
var schemaJSON []byte

// Schema returns the manifest's JSON Schema (draft 2020-12).
func Schema() []byte { return bytes.Clone(schemaJSON) }

// Kind is a way a plugin can run.
type Kind string

const (
	// KindInProcess is a Go plugin compiled into the host.
	KindInProcess Kind = "in-process"
	// KindSandboxed is a plugin that runs as its own confined executable.
	KindSandboxed Kind = "sandboxed"
)

// Manifest is the content of plugin.yaml. The schema documents each field.
type Manifest struct {
	APIVersion  string        `json:"apiVersion"`
	ID          string        `json:"id"`
	Version     string        `json:"version"`
	Contract    string        `json:"contract"`
	Kinds       []Kind        `json:"kinds"`
	BuildTags   []string      `json:"buildTags,omitempty"`
	Services    []Service     `json:"services,omitempty"`
	Permissions []string      `json:"permissions,omitempty"`
	Requires    []Requirement `json:"requires,omitempty"`
}

// Service is one protobuf service a plugin serves.
type Service struct {
	Name          string `json:"name"`
	DescriptorSet string `json:"descriptorSet"`
}

// Requirement is one thing a plugin needs: exactly one of ExtensionPoint and
// Plugin is set.
type Requirement struct {
	ExtensionPoint string `json:"extensionPoint,omitempty"`
	Plugin         string `json:"plugin,omitempty"`
	Version        string `json:"version"`
	Optional       bool   `json:"optional,omitempty"`
}

// APIVersionError reports a manifest written for another apiVersion, or for
// none.
type APIVersionError struct {
	Got string
}

func (e *APIVersionError) Error() string {
	return fmt.Sprintf("plugin manifest: apiVersion %q is not supported, want %q", e.Got, APIVersion)
}

// FieldError reports one field that breaks the schema or a rule between
// fields. Parse and Validate join one per problem.
type FieldError struct {
	// Field is the JSON Pointer of the value, "/" for the whole document.
	Field  string
	Reason string
}

func (e *FieldError) Error() string {
	return fmt.Sprintf("plugin manifest: %s: %s", e.Field, e.Reason)
}

// Parse reads a plugin.yaml document and validates it. An unknown field, a
// repeated key and a second YAML document are refused.
func Parse(data []byte) (*Manifest, error) {
	dec := yaml.NewDecoder(bytes.NewReader(data))
	var doc any
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, &FieldError{Field: "/", Reason: "the document is empty"}
		}
		return nil, fmt.Errorf("plugin manifest: read YAML: %w", err)
	}
	var extra any
	switch err := dec.Decode(&extra); {
	case err == nil:
		return nil, &FieldError{Field: "/", Reason: "more than one YAML document"}
	case !errors.Is(err, io.EOF):
		return nil, fmt.Errorf("plugin manifest: read YAML: %w", err)
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("plugin manifest: not a JSON-compatible document: %w", err)
	}
	if err := checkSchema(raw); err != nil {
		return nil, err
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("plugin manifest: decode: %w", err)
	}
	if err := m.checkRules(); err != nil {
		return nil, err
	}
	return &m, nil
}

// Validate checks a manifest built in Go against the same schema and rules
// Parse applies.
func (m *Manifest) Validate() error {
	raw, err := json.Marshal(m)
	if err != nil {
		return fmt.Errorf("plugin manifest: encode: %w", err)
	}
	if err := checkSchema(raw); err != nil {
		return err
	}
	return m.checkRules()
}

var compiledSchema = sync.OnceValues(func() (*jsonschema.Schema, error) {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(schemaJSON))
	if err != nil {
		return nil, fmt.Errorf("plugin manifest: read schema: %w", err)
	}
	c := jsonschema.NewCompiler()
	if err := c.AddResource(FileName, doc); err != nil {
		return nil, fmt.Errorf("plugin manifest: add schema: %w", err)
	}
	s, err := c.Compile(FileName)
	if err != nil {
		return nil, fmt.Errorf("plugin manifest: compile schema: %w", err)
	}
	return s, nil
})

// checkSchema validates a JSON document against the schema. The apiVersion is
// looked at first, so a manifest of another version is reported as that and
// not as a list of fields this version does not know.
func checkSchema(raw []byte) error {
	doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("plugin manifest: decode: %w", err)
	}
	if obj, ok := doc.(map[string]any); ok {
		if got, _ := obj["apiVersion"].(string); got != APIVersion {
			return &APIVersionError{Got: got}
		}
	}
	s, err := compiledSchema()
	if err != nil {
		return err
	}
	err = s.Validate(doc)
	var ve *jsonschema.ValidationError
	if errors.As(err, &ve) {
		return errors.Join(fieldErrors(ve, message.NewPrinter(language.English))...)
	}
	if err != nil {
		return fmt.Errorf("plugin manifest: validate: %w", err)
	}
	return nil
}

// fieldErrors turns the leaves of a schema validation error into FieldErrors.
func fieldErrors(ve *jsonschema.ValidationError, p *message.Printer) []error {
	if len(ve.Causes) == 0 {
		return []error{&FieldError{
			Field:  "/" + strings.Join(ve.InstanceLocation, "/"),
			Reason: ve.ErrorKind.LocalizedString(p),
		}}
	}
	var out []error
	for _, c := range ve.Causes {
		out = append(out, fieldErrors(c, p)...)
	}
	return out
}

// checkRules applies the rules between fields. The schema has passed, so every
// field has its form.
func (m *Manifest) checkRules() error {
	var errs []error
	bad := func(field, format string, args ...any) {
		errs = append(errs, &FieldError{Field: field, Reason: fmt.Sprintf(format, args...)})
	}

	if reason := idProblem(m.ID); reason != "" {
		bad("/id", "%s", reason)
	}
	if _, err := ParseRange(m.Contract); err != nil {
		bad("/contract", "%v", err)
	}

	services := map[string]bool{}
	for i, s := range m.Services {
		field := fmt.Sprintf("/services/%d", i)
		pkg := s.Name[:strings.LastIndexByte(s.Name, '.')]
		if pkg != m.ID+".v1" && pkg != "ext."+m.ID+".v1" {
			bad(field+"/name", "package %q is neither %q nor %q", pkg, m.ID+".v1", "ext."+m.ID+".v1")
		}
		if services[s.Name] {
			bad(field+"/name", "service %q is named twice", s.Name)
		}
		services[s.Name] = true
		if !fs.ValidPath(s.DescriptorSet) || s.DescriptorSet == "." || strings.ContainsAny(s.DescriptorSet, `\:`) {
			bad(field+"/descriptorSet", "%q is not a relative slash-separated path inside the package", s.DescriptorSet)
		}
	}

	required := map[Requirement]bool{}
	for i, r := range m.Requires {
		field := fmt.Sprintf("/requires/%d", i)
		if r.Plugin != "" {
			if reason := idProblem(r.Plugin); reason != "" {
				bad(field+"/plugin", "%s", reason)
			}
			if r.Plugin == m.ID {
				bad(field+"/plugin", "the plugin requires itself")
			}
		}
		if _, err := ParseRange(r.Version); err != nil {
			bad(field+"/version", "%v", err)
		}
		key := Requirement{ExtensionPoint: r.ExtensionPoint, Plugin: r.Plugin}
		if required[key] {
			bad(field, "%q is required twice", r.ExtensionPoint+r.Plugin)
		}
		required[key] = true
	}
	return errors.Join(errs...)
}

// projectLabels are the first labels of the ids of our own plugins.
var projectLabels = []string{"qrdb", "quicbaas", "xkms", "trusted_platform"}

// reservedLabels may start no id at all: ext is the prefix of services added
// at run time, plugin the package of the contract itself, and google and grpc
// the packages of the protobuf and gRPC runtimes.
var reservedLabels = []string{"ext", "plugin", "google", "grpc"}

// idProblem says what is wrong with an id that matches the schema's pattern,
// or "" when nothing is.
func idProblem(id string) string {
	labels := strings.Split(id, ".")
	switch {
	case slices.Contains(reservedLabels, labels[0]):
		return fmt.Sprintf("id %q starts with the reserved label %q", id, labels[0])
	case slices.Contains(projectLabels, labels[0]):
		if len(labels) != 2 {
			return fmt.Sprintf("id %q starts with the project label %q, so it must be %s.<name>", id, labels[0], labels[0])
		}
	case len(labels) < 3:
		return fmt.Sprintf("id %q is not a reversed domain and a name, such as com.example.invoices", id)
	}
	return ""
}
