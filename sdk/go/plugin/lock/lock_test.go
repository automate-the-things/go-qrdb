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

package lock

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	digestA = "h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="
	digestB = "h1:n4bQgYhMfWWaL+qgxVrQFaO/TxsrC4Is0V1sFbDwCgg="
)

const validLock = `apiVersion: v1
plugins:
  - id: example.alpha
    repository: example.com/alpha
    version: v1.2.3
    digest: ` + digestA + `
    tag: plugin_alpha
  - id: com.example.beta
    repository: example.com/beta/v2
    version: v2.0.0-rc.1
    digest: ` + digestB + `
    tag: plugin_beta
`

func alpha() Entry {
	return Entry{ID: "example.alpha", Repository: "example.com/alpha", Version: "v1.2.3", Digest: digestA, Tag: "plugin_alpha"}
}

func beta() Entry {
	return Entry{ID: "com.example.beta", Repository: "example.com/beta/v2", Version: "v2.0.0-rc.1", Digest: digestB, Tag: "plugin_beta"}
}

func TestParse_ReadsEveryField(t *testing.T) {
	l, err := Parse([]byte(validLock))
	require.NoError(t, err)
	require.Equal(t, &Lock{APIVersion: APIVersion, Plugins: []Entry{alpha(), beta()}}, l)
}

func TestParse_NoPlugins(t *testing.T) {
	l, err := Parse([]byte("apiVersion: v1\nplugins: []\n"))
	require.NoError(t, err)
	require.Empty(t, l.Plugins)
}

func TestParse_LeadingDocumentMarker(t *testing.T) {
	l, err := Parse([]byte("# the lock\n---\n" + validLock))
	require.NoError(t, err)
	require.Len(t, l.Plugins, 2)
}

func TestParse_RefusesUnknownField(t *testing.T) {
	for name, tc := range map[string]struct{ data, field string }{
		"top level": {validLock + "extra: 1\n", "extra"},
		"entry":     {strings.Replace(validLock, "    tag: plugin_alpha", "    tag: plugin_alpha\n    publisher: someone", 1), "publisher"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.data))
			require.ErrorIs(t, err, ErrInvalid)
			require.ErrorContains(t, err, tc.field)
		})
	}
}

func TestParse_RefusesMalformedFile(t *testing.T) {
	for name, tc := range map[string]struct{ data, want string }{
		"empty":               {"", "apiVersion"},
		"not YAML":            {"plugins: [", "yaml"},
		"second document":     {validLock + "---\napiVersion: v1\n", "more than one YAML document"},
		"malformed second":    {validLock + "---\nplugins: [\n", "more than one YAML document"},
		"no plugins key":      {"apiVersion: v1\n", "plugins is missing"},
		"null plugins":        {"apiVersion: v1\nplugins:\n", "plugins has the wrong type"},
		"no apiVersion":       {"plugins: []\n", "apiVersion"},
		"unknown apiVersion":  {"apiVersion: v2\nplugins: []\n", `apiVersion "v2"`},
		"null entry":          {"apiVersion: v1\nplugins:\n  -\n", "entry 1"},
		"key written twice":   {"apiVersion: v1\nplugins: []\nplugins: []\n", "already defined"},
		"plugins not a list":  {"apiVersion: v1\nplugins: alpha\n", "plugins has the wrong type"},
		"bare second":         {validLock + "...\nplugins: []\n", "more than one YAML document"},
		"second after CR":     {"apiVersion: v1\rplugins: []\r---\rplugins: []\r", "more than one YAML document"},
		"field not a string":  {strings.Replace(validLock, "plugin_alpha", "12", 1), "entry 1: tag is not a string"},
		"field in upper case": {strings.Replace(validLock, "id: example.alpha", "ID: example.alpha", 1), `unknown field "ID"`},
		"document not a map":  {"- alpha\n", "cannot unmarshal"},
		"invalid entry field": {strings.Replace(validLock, "v1.2.3", "v1.2", 1), "example.alpha"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.data))
			require.ErrorIs(t, err, ErrInvalid)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestValidate_DuplicateID(t *testing.T) {
	second := beta()
	second.ID = alpha().ID
	err := (&Lock{APIVersion: APIVersion, Plugins: []Entry{alpha(), second}}).Validate()
	require.ErrorIs(t, err, ErrDuplicate)
	var pe *PluginError
	require.ErrorAs(t, err, &pe)
	require.Equal(t, alpha().ID, pe.ID)
	require.Equal(t, second.Repository, pe.Repository)
	require.ErrorContains(t, err, "entry 2")
}

func TestValidate_DuplicateRepository(t *testing.T) {
	second := alpha()
	second.ID = "example.other"
	err := (&Lock{APIVersion: APIVersion, Plugins: []Entry{alpha(), second}}).Validate()
	require.ErrorIs(t, err, ErrDuplicate)
	require.ErrorContains(t, err, "example.other")
}

func TestValidate_DigestForm(t *testing.T) {
	for name, digest := range map[string]string{
		"empty":          "",
		"no prefix":      strings.TrimPrefix(digestA, "h1:"),
		"other prefix":   "sha256:" + strings.TrimPrefix(digestA, "h1:"),
		"not base64":     "h1:not base64",
		"short":          "h1:AAAA",
		"no padding":     strings.TrimSuffix(digestA, "="),
		"line break":     digestA + "\n",
		"trailing bits":  "h1:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFV=",
		"prefix only":    "h1:",
		"hex of the sum": "h1:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	} {
		t.Run(name, func(t *testing.T) {
			e := alpha()
			e.Digest = digest
			err := (&Lock{APIVersion: APIVersion, Plugins: []Entry{e}}).Validate()
			require.ErrorIs(t, err, ErrInvalid)
			require.ErrorContains(t, err, "digest")
			require.ErrorContains(t, err, e.ID)
		})
	}
}

func TestValidate_EntryFields(t *testing.T) {
	for name, tc := range map[string]struct {
		edit func(*Entry)
		want string
	}{
		"no id":                 {func(e *Entry) { e.ID = "" }, "id"},
		"one label":             {func(e *Entry) { e.ID = "alpha" }, "id"},
		"upper-case id":         {func(e *Entry) { e.ID = "example.Alpha" }, "id"},
		"empty label":           {func(e *Entry) { e.ID = "example..alpha" }, "id"},
		"no repository":         {func(e *Entry) { e.Repository = "" }, "repository"},
		"repository URL":        {func(e *Entry) { e.Repository = "https://example.com/alpha" }, "repository"},
		"no version":            {func(e *Entry) { e.Version = "" }, "version"},
		"version not canonical": {func(e *Entry) { e.Version = "v1.2" }, "version"},
		"version of other path": {func(e *Entry) { e.Version = "v2.0.0" }, "version"},
		"no tag":                {func(e *Entry) { e.Tag = "" }, "tag"},
		"tag expression":        {func(e *Entry) { e.Tag = "a && b" }, "tag"},
	} {
		t.Run(name, func(t *testing.T) {
			e := alpha()
			tc.edit(&e)
			err := (&Lock{APIVersion: APIVersion, Plugins: []Entry{e}}).Validate()
			require.ErrorIs(t, err, ErrInvalid)
			require.ErrorContains(t, err, tc.want)
			var pe *PluginError
			require.ErrorAs(t, err, &pe)
			require.Equal(t, e.ID, pe.ID)
		})
	}
}

func TestValidate_ReportsEveryEntry(t *testing.T) {
	a, b := alpha(), beta()
	a.Digest, b.Tag = "", ""
	err := (&Lock{APIVersion: APIVersion, Plugins: []Entry{a, b}}).Validate()
	require.ErrorContains(t, err, a.ID)
	require.ErrorContains(t, err, b.ID)
}
