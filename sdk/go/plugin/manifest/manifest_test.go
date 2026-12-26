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

package manifest

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

const full = `apiVersion: plugin.v1
id: com.example.invoices
version: 1.4.0-alpha
contract: ">=1.0.0 <2.0.0"
kinds: [in-process, sandboxed]
buildTags: [plugin_invoices]
services:
  - name: com.example.invoices.v1.InvoiceService
    descriptorSet: proto/invoices.binpb
  - name: ext.com.example.invoices.v1.ReportService
    descriptorSet: proto/invoices.binpb
permissions: ["invoices:issue", "invoices:read"]
requires:
  - extensionPoint: quicbaas.console
    version: ">=1.0.0"
  - plugin: xkms.signer
    version: "=2.1.0"
    optional: true
`

func fullManifest() *Manifest {
	return &Manifest{
		APIVersion: APIVersion,
		ID:         "com.example.invoices",
		Version:    "1.4.0-alpha",
		Contract:   ">=1.0.0 <2.0.0",
		Kinds:      []Kind{KindInProcess, KindSandboxed},
		BuildTags:  []string{"plugin_invoices"},
		Services: []Service{
			{Name: "com.example.invoices.v1.InvoiceService", DescriptorSet: "proto/invoices.binpb"},
			{Name: "ext.com.example.invoices.v1.ReportService", DescriptorSet: "proto/invoices.binpb"},
		},
		Permissions: []string{"invoices:issue", "invoices:read"},
		Requires: []Requirement{
			{ExtensionPoint: "quicbaas.console", Version: ">=1.0.0"},
			{Plugin: "xkms.signer", Version: "=2.1.0", Optional: true},
		},
	}
}

// wantFieldError fails unless err holds a FieldError on field whose reason
// contains reason.
func wantFieldError(t *testing.T, err error, field, reason string) {
	t.Helper()
	if err == nil {
		t.Fatalf("no error, want one on %s", field)
	}
	errs := []error{err}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		errs = joined.Unwrap()
	}
	for _, e := range errs {
		var fe *FieldError
		if errors.As(e, &fe) && fe.Field == field && strings.Contains(fe.Reason, reason) {
			return
		}
	}
	t.Fatalf("no FieldError on %s containing %q in: %v", field, reason, err)
}

func TestParse_Full(t *testing.T) {
	got, err := Parse([]byte(full))
	if err != nil {
		t.Fatal(err)
	}
	if want := fullManifest(); !reflect.DeepEqual(got, want) {
		t.Fatalf("got  %+v\nwant %+v", got, want)
	}
	if err := got.Validate(); err != nil {
		t.Fatalf("Validate refuses what Parse accepted: %v", err)
	}
}

func TestParse_RefusesUnknownField(t *testing.T) {
	for name, tc := range map[string]struct{ doc, field, reason string }{
		"top level":   {full + "publisher: Example Inc\n", "/", "publisher"},
		"service":     {strings.Replace(full, "  - name: com", "  - port: 1\n    name: com", 1), "/services/0", "port"},
		"requirement": {full + "    reason: signing\n", "/requires/1", "reason"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := Parse([]byte(tc.doc))
			wantFieldError(t, err, tc.field, tc.reason)
		})
	}
}

func TestParse_RefusesMalformedDocument(t *testing.T) {
	for name, tc := range map[string]struct{ doc, want string }{
		"empty":           {"", "empty"},
		"not YAML":        {"id: [", "read YAML"},
		"not a mapping":   {"- plugin.v1", "want object"},
		"repeated key":    {full + "id: com.example.other\n", "already defined"},
		"second document": {full + "---\nid: x\n", "more than one"},
		"broken second":   {full + "---\nid: [\n", "read YAML"},
		"not a number":    {full + "extra: .nan\n", "JSON-compatible"},
	} {
		t.Run(name, func(t *testing.T) {
			m, err := Parse([]byte(tc.doc))
			if err == nil || m != nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Parse = %v, %v; want an error containing %q", m, err, tc.want)
			}
		})
	}
}

func TestValidate_APIVersion(t *testing.T) {
	for _, v := range []string{"", "plugin.v2", "v1"} {
		m := fullManifest()
		m.APIVersion = v
		var ae *APIVersionError
		if err := m.Validate(); !errors.As(err, &ae) || ae.Got != v {
			t.Errorf("Validate with apiVersion %q = %v, want an APIVersionError", v, err)
		}
	}
	// A later version's fields are unknown here; the version is what is reported.
	var ae *APIVersionError
	_, err := Parse([]byte("apiVersion: plugin.v2\nnewField: 1\n"))
	if !errors.As(err, &ae) || ae.Got != "plugin.v2" {
		t.Errorf("Parse = %v, want an APIVersionError for plugin.v2", err)
	}
	if _, err = Parse([]byte("id: com.example.invoices\n")); !errors.As(err, &ae) {
		t.Errorf("Parse without apiVersion = %v, want an APIVersionError", err)
	}
}

func TestValidate_IDForms(t *testing.T) {
	for id, reason := range map[string]string{
		"qrdb.audit":              "",
		"quicbaas.mail":           "",
		"xkms.signer":             "",
		"trusted_platform.tpm":    "",
		"com.example.invoices":    "",
		"uk.co.my_shop.till":      "",
		"qrdb.audit.extra":        "must be qrdb.<name>",
		"xkms.com.example":        "must be xkms.<name>",
		"example.invoices":        "not a reversed domain",
		"ext.example.invoices":    `reserved label "ext"`,
		"plugin.example.invoices": `reserved label "plugin"`,
		"google.example.invoices": `reserved label "google"`,
		"grpc.health":             `reserved label "grpc"`,
		"invoices":                "does not match pattern",
		"com.Example.invoices":    "does not match pattern",
		"com.my-shop.invoices":    "does not match pattern",
		"com..invoices":           "does not match pattern",
		"com.example.invoices\n":  "does not match pattern",
		"":                        "does not match pattern",
		"com.example." + strings.Repeat("a", 128): "maxLength",
	} {
		m := fullManifest()
		m.ID, m.Services, m.Requires = id, nil, nil
		err := m.Validate()
		if reason == "" {
			if err != nil {
				t.Errorf("id %q refused: %v", id, err)
			}
			continue
		}
		t.Run(id, func(t *testing.T) { wantFieldError(t, err, "/id", reason) })
	}
}

func TestValidate_ProtoPackageMatchesID(t *testing.T) {
	for name, ok := range map[string]bool{
		"com.example.invoices.v1.InvoiceService":        true,
		"ext.com.example.invoices.v1.InvoiceService":    true,
		"com.example.invoices.InvoiceService":           false,
		"com.example.invoices.v2.InvoiceService":        false,
		"com.example.invoices.v1.sub.InvoiceService":    false,
		"com.example.other.v1.InvoiceService":           false,
		"qrdb.v1.KVService":                             false,
		"ext.ext.com.example.invoices.v1.InvoiceServic": false,
	} {
		m := fullManifest()
		m.Services = []Service{{Name: name, DescriptorSet: "a.binpb"}}
		err := m.Validate()
		if ok {
			if err != nil {
				t.Errorf("service %q refused: %v", name, err)
			}
			continue
		}
		t.Run(name, func(t *testing.T) { wantFieldError(t, err, "/services/0/name", "is neither") })
	}
}

func TestValidate_Refusals(t *testing.T) {
	for name, tc := range map[string]struct {
		change        func(*Manifest)
		field, reason string
	}{
		"version with v":     {func(m *Manifest) { m.Version = "v1.0.0" }, "/version", "pattern"},
		"short version":      {func(m *Manifest) { m.Version = "1.0" }, "/version", "pattern"},
		"contract no op":     {func(m *Manifest) { m.Contract = "1.0.0" }, "/contract", "pattern"},
		"contract bad":       {func(m *Manifest) { m.Contract = ">=1.0" }, "/contract", "SemVer"},
		"no kind":            {func(m *Manifest) { m.Kinds = nil }, "/kinds", "array"},
		"unknown kind":       {func(m *Manifest) { m.Kinds = []Kind{"in-process", "remote"} }, "/kinds/1", "one of"},
		"kind twice":         {func(m *Manifest) { m.Kinds = []Kind{"in-process", "in-process"} }, "/kinds", "equal"},
		"in process, no tag": {func(m *Manifest) { m.BuildTags = nil }, "/", "buildTags"},
		"sandboxed with tag": {func(m *Manifest) { m.Kinds = []Kind{KindSandboxed} }, "/buildTags", "false"},
		"tag expression":     {func(m *Manifest) { m.BuildTags = []string{"a b"} }, "/buildTags/0", "pattern"},
		"service twice":      {func(m *Manifest) { m.Services[1] = m.Services[0] }, "/services/1/name", "named twice"},
		"path climbs":        {func(m *Manifest) { m.Services[0].DescriptorSet = "../a" }, "/services/0/descriptorSet", "relative"},
		"path absolute":      {func(m *Manifest) { m.Services[0].DescriptorSet = "/a" }, "/services/0/descriptorSet", "relative"},
		"path is package":    {func(m *Manifest) { m.Services[0].DescriptorSet = "." }, "/services/0/descriptorSet", "relative"},
		"path backslash":     {func(m *Manifest) { m.Services[0].DescriptorSet = `..\a` }, "/services/0/descriptorSet", "relative"},
		"wildcard grant":     {func(m *Manifest) { m.Permissions = []string{"kv:*"} }, "/permissions/0", "pattern"},
		"requires nothing":   {func(m *Manifest) { m.Requires[0].ExtensionPoint = "" }, "/requires/0", "missing"},
		"requires both":      {func(m *Manifest) { m.Requires[0].Plugin = "xkms.a" }, "/requires/0", "oneOf"},
		"requires itself":    {func(m *Manifest) { m.Requires[1].Plugin = m.ID }, "/requires/1/plugin", "itself"},
		"requires bad id":    {func(m *Manifest) { m.Requires[1].Plugin = "ext.a.b" }, "/requires/1/plugin", "reserved"},
		"requires bad range": {func(m *Manifest) { m.Requires[1].Version = ">=01.0.0" }, "/requires/1/version", "SemVer"},
		"requires twice":     {func(m *Manifest) { m.Requires = append(m.Requires, m.Requires[1]) }, "/requires/2", "twice"},
	} {
		t.Run(name, func(t *testing.T) {
			m := fullManifest()
			tc.change(m)
			wantFieldError(t, m.Validate(), tc.field, tc.reason)
		})
	}
}

// TestSchema_IsACopy keeps a caller from changing the schema Validate uses.
func TestSchema_IsACopy(t *testing.T) {
	clear(Schema())
	if !strings.Contains(string(Schema()), `"const": "`+APIVersion+`"`) {
		t.Fatal("Schema does not hold the apiVersion after a caller cleared its copy")
	}
}

func TestRange_Contains(t *testing.T) {
	for _, tc := range []struct {
		r, v string
		want bool
	}{
		{">=1.2.0 <2.0.0", "1.2.0", true},
		{">=1.2.0 <2.0.0", "1.10.0", true},
		{">=1.2.0 <2.0.0", "1.1.9", false},
		{">=1.2.0 <2.0.0", "1.2.0-alpha", false},
		{">=1.2.0 <2.0.0", "2.0.0", false},
		{">=1.2.0 <2.0.0", "2.0.0-alpha", true},
		{">=1.2.0 <2.0.0-0", "2.0.0-alpha", false},
		{">1.0.0", "1.0.0", false},
		{">1.0.0", "1.0.1", true},
		{"<=1.0.0", "1.0.0", true},
		{"<=1.0.0", "1.0.1", false},
		{"=1.0.0", "1.0.0+build.5", true},
		{"=1.0.0", "1.0.1", false},
		{">=1.0.0", "v1.0.0", false},
		{">=1.0.0", "2", false},
		{">=1.0.0", "", false},
	} {
		r, err := ParseRange(tc.r)
		if err != nil {
			t.Fatal(err)
		}
		if got := r.Contains(tc.v); got != tc.want {
			t.Errorf("%q contains %q = %v, want %v", tc.r, tc.v, got, tc.want)
		}
	}
	if (Range{}).Contains("1.0.0") {
		t.Error("the zero Range contains a version")
	}
}

func TestParseRange_Refuses(t *testing.T) {
	for _, s := range []string{"", " ", "1.0.0", ">=", ">=1", ">=1.0", ">=v1.0.0", ">=1.0.0  <2.0.0", ">=1.0.0,<2.0.0", "~1.0.0", "> 1.0.0"} {
		if _, err := ParseRange(s); err == nil {
			t.Errorf("ParseRange(%q) accepted", s)
		}
	}
}
