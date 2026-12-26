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

// Package lock is the plugin lock file of a distribution: the closed set of
// in-process plugins its binary is built with.
//
// The lock file is named plugins.lock and sits beside the go.mod of the
// distribution's main module. It is one YAML document:
//
//	apiVersion: v1
//	plugins:
//	  - id: example.reference
//	    repository: example.com/reference-plugin
//	    version: v1.0.0
//	    digest: h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=
//	    tag: plugin_reference
//
// Every field is required and an unknown one is refused. A distribution with
// no plugins writes `plugins: []`. The digest is the Go module hash (h1:) of
// the module zip: the value go.sum records, the Go toolchain verifies on
// download and a built binary carries in its build info, so one value is
// compared at build time and at run time.
//
// Command pluginlock (cmd/pluginlock) checks a distribution's go.mod and
// go.sum against its lock.
package lock

import (
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/jeremyhahn/go-codec/pkg/yaml"
	"golang.org/x/mod/module"
)

const (
	// FileName is the lock file's name, beside the distribution's go.mod.
	FileName = "plugins.lock"
	// APIVersion is the one schema version this package reads.
	APIVersion = "v1"

	digestPrefix = "h1:"
	digestSize   = 32
)

var (
	// ErrInvalid reports a lock file that does not follow the schema.
	ErrInvalid = errors.New("invalid plugin lock")
	// ErrDuplicate reports two entries with one id or one repository.
	ErrDuplicate = errors.New("duplicate plugin")
)

var (
	idForm  = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]*(\.[a-z0-9][a-z0-9_-]*)+$`)
	tagForm = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.]*$`)
)

// Lock is a parsed lock file.
type Lock struct {
	// APIVersion is the schema version; the constant APIVersion is the one
	// Validate accepts.
	APIVersion string
	// Plugins is the set, one entry per plugin, in file order.
	Plugins []Entry
}

// Entry is one in-process plugin.
type Entry struct {
	// ID is the plugin's id, two or more lower-case labels joined by dots.
	ID string
	// Repository is the plugin's Go module path.
	Repository string
	// Version is the module version, in canonical form (v1.2.3).
	Version string
	// Digest is the Go module hash of the module zip, "h1:" and base64.
	Digest string
	// Tag is the build tag the plugin is compiled in under.
	Tag string
}

// PluginError is a refusal that concerns one plugin, which it names.
type PluginError struct {
	// ID is the plugin's id; empty when the lock holds no entry for the
	// module or the entry has no id.
	ID string
	// Repository is the plugin's Go module path.
	Repository string
	// Err is the cause; it wraps one of this package's sentinel errors.
	Err error
}

func (e *PluginError) Error() string {
	if e.ID == "" {
		return fmt.Sprintf("plugin module %q: %v", e.Repository, e.Err)
	}
	return fmt.Sprintf("plugin %q (%s): %v", e.ID, e.Repository, e.Err)
}

func (e *PluginError) Unwrap() error { return e.Err }

// Parse reads and validates a lock file. A field the schema does not hold, a
// second document and an empty file are refused with ErrInvalid.
func Parse(data []byte) (*Lock, error) {
	if !oneDocument(string(data)) {
		return nil, fmt.Errorf("%w: more than one YAML document", ErrInvalid)
	}
	var file map[string]any
	if err := yaml.New[map[string]any]().Unmarshal(data, &file); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	var (
		l       Lock
		plugins []any
	)
	for key, value := range file {
		var ok bool
		switch key {
		case "apiVersion":
			l.APIVersion, ok = value.(string)
		case "plugins":
			plugins, ok = value.([]any)
		default:
			return nil, fmt.Errorf("%w: unknown field %q", ErrInvalid, key)
		}
		if !ok {
			return nil, fmt.Errorf("%w: %s has the wrong type or no value", ErrInvalid, key)
		}
	}
	if plugins != nil {
		l.Plugins = make([]Entry, len(plugins))
	}
	for i, value := range plugins {
		if err := l.Plugins[i].read(value); err != nil {
			return nil, fmt.Errorf("%w: entry %d: %w", ErrInvalid, i+1, err)
		}
	}
	if err := l.Validate(); err != nil {
		return nil, err
	}
	return &l, nil
}

// read sets the entry from its decoded YAML mapping.
func (e *Entry) read(value any) error {
	fields, ok := value.(map[string]any)
	if !ok {
		return errors.New("not a mapping of the entry's fields")
	}
	targets := map[string]*string{
		"id": &e.ID, "repository": &e.Repository, "version": &e.Version, "digest": &e.Digest, "tag": &e.Tag,
	}
	for key, v := range fields {
		target, known := targets[key]
		if !known {
			return fmt.Errorf("unknown field %q", key)
		}
		if *target, ok = v.(string); !ok {
			return fmt.Errorf("%s is not a string", key)
		}
	}
	return nil
}

// oneDocument reports whether no document marker follows the first line of
// content. The decoder reads the first document and ignores the rest. YAML
// allows a line that starts with a marker nowhere inside a document.
func oneDocument(data string) bool {
	content := false
	for line := range strings.FieldsFuncSeq(strings.TrimPrefix(data, "\ufeff"), isLineBreak) {
		switch {
		case strings.HasPrefix(line, "..."), strings.HasPrefix(line, "---") && content:
			return false
		case strings.TrimSpace(line) != "" && !strings.HasPrefix(line, "#") && !strings.HasPrefix(line, "%"):
			content = true
		}
	}
	return true
}

// isLineBreak reports a line break of the YAML decoder.
func isLineBreak(r rune) bool {
	return r == '\n' || r == '\r' || r == '\u0085' || r == '\u2028' || r == '\u2029'
}

// Validate checks every entry against the schema and returns every problem,
// joined. A problem with one entry is a *PluginError.
func (l *Lock) Validate() error {
	var errs []error
	if l.APIVersion != APIVersion {
		errs = append(errs, fmt.Errorf("%w: apiVersion %q, want %q", ErrInvalid, l.APIVersion, APIVersion))
	}
	if l.Plugins == nil {
		errs = append(errs, fmt.Errorf("%w: plugins is missing; a distribution with none writes `plugins: []`", ErrInvalid))
	}
	ids := make(map[string]bool, len(l.Plugins))
	repos := make(map[string]bool, len(l.Plugins))
	for i, e := range l.Plugins {
		refuse := func(err error) {
			errs = append(errs, &PluginError{ID: e.ID, Repository: e.Repository, Err: fmt.Errorf("entry %d: %w", i+1, err)})
		}
		for _, err := range e.problems() {
			refuse(err)
		}
		if e.ID != "" && ids[e.ID] {
			refuse(fmt.Errorf("%w: the id is in an earlier entry", ErrDuplicate))
		}
		if e.Repository != "" && repos[e.Repository] {
			refuse(fmt.Errorf("%w: the repository is in an earlier entry", ErrDuplicate))
		}
		ids[e.ID] = true
		repos[e.Repository] = true
	}
	return errors.Join(errs...)
}

// problems returns what is wrong with the entry on its own.
func (e Entry) problems() []error {
	var errs []error
	if !idForm.MatchString(e.ID) {
		errs = append(errs, fmt.Errorf("%w: id %q is not two or more lower-case labels joined by dots", ErrInvalid, e.ID))
	}
	if err := module.Check(e.Repository, e.Version); err != nil {
		errs = append(errs, fmt.Errorf("%w: repository and version: %w", ErrInvalid, err))
	} else if module.CanonicalVersion(e.Version) != e.Version {
		errs = append(errs, fmt.Errorf("%w: version %q is not canonical, want v1.2.3", ErrInvalid, e.Version))
	}
	if err := checkDigest(e.Digest); err != nil {
		errs = append(errs, fmt.Errorf("%w: digest %q: %w", ErrInvalid, e.Digest, err))
	}
	if !tagForm.MatchString(e.Tag) {
		errs = append(errs, fmt.Errorf("%w: tag %q is not a build tag", ErrInvalid, e.Tag))
	}
	return errs
}

// checkDigest refuses anything but "h1:" and the padded base64 of a SHA-256.
func checkDigest(digest string) error {
	encoded, ok := strings.CutPrefix(digest, digestPrefix)
	if !ok {
		return errors.New("want a Go module hash, h1:<base64>")
	}
	sum, err := base64.StdEncoding.Strict().DecodeString(encoded)
	if err != nil {
		return fmt.Errorf("decode base64: %w", err)
	}
	// The decoder skips line breaks, so the encoding is compared as well.
	if len(sum) != digestSize || base64.StdEncoding.EncodeToString(sum) != encoded {
		return fmt.Errorf("want the base64 of %d bytes", digestSize)
	}
	return nil
}
