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

package abac

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func writePolicy(t *testing.T, dir, file, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, file), []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLoadDir(t *testing.T) {
	dir := t.TempDir()
	writePolicy(t, dir, "b.yaml", "apiVersion: abac.qrdb.automatethethings.com/v1\nkind: Policy\nmetadata:\n  name: policy-b\n  tenant: t1\nspec:\n  rules:\n    - name: r1\n      effect: allow\n      actions: [\"read\"]\n      resources: [\"/b/**\"]\n")
	writePolicy(t, dir, "a.yml", "apiVersion: abac.qrdb.automatethethings.com/v1\nkind: Policy\nmetadata:\n  name: policy-a\n  tenant: t1\nspec:\n  rules:\n    - name: r1\n      effect: deny\n      actions: [\"write\"]\n      resources: [\"/a/**\"]\n")
	writePolicy(t, dir, "ignored.txt", "not a policy")
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o750); err != nil {
		t.Fatal(err)
	}

	policies, err := LoadDir(dir)
	if err != nil {
		t.Fatalf("LoadDir() error = %v", err)
	}
	if len(policies) != 2 {
		t.Fatalf("loaded %d policies, want 2", len(policies))
	}
	// Lexical file order: a.yml before b.yaml.
	if policies[0].Metadata.Name != "policy-a" || policies[1].Metadata.Name != "policy-b" {
		t.Errorf("load order = [%s, %s], want [policy-a, policy-b]",
			policies[0].Metadata.Name, policies[1].Metadata.Name)
	}
}

func TestLoadFile_MultiDocument(t *testing.T) {
	dir := t.TempDir()
	multi := "apiVersion: abac.qrdb.automatethethings.com/v1\nkind: Policy\nmetadata:\n  name: first\n  tenant: t1\nspec:\n  rules:\n    - name: r1\n      effect: allow\n      actions: [\"read\"]\n      resources: [\"/x/**\"]\n" +
		"---\n" +
		"apiVersion: abac.qrdb.automatethethings.com/v1\nkind: Policy\nmetadata:\n  name: second\n  tenant: t2\nspec:\n  rules:\n    - name: r1\n      effect: deny\n      actions: [\"write\"]\n      resources: [\"/y/**\"]\n"
	writePolicy(t, dir, "multi.yaml", multi)

	policies, err := LoadFile(filepath.Join(dir, "multi.yaml"))
	if err != nil {
		t.Fatalf("LoadFile() error = %v", err)
	}
	if len(policies) != 2 {
		t.Fatalf("loaded %d policies, want 2", len(policies))
	}
	if policies[0].Metadata.Name != "first" || policies[1].Metadata.Name != "second" {
		t.Errorf("names = [%s, %s], want [first, second]", policies[0].Metadata.Name, policies[1].Metadata.Name)
	}
	if policies[1].Metadata.Tenant != "t2" {
		t.Errorf("second tenant = %q, want t2", policies[1].Metadata.Tenant)
	}
}

func TestLoadFile_InvalidPolicy(t *testing.T) {
	dir := t.TempDir()
	// Parses fine but fails validation: no rules.
	writePolicy(t, dir, "invalid.yaml", "apiVersion: abac.qrdb.automatethethings.com/v1\nkind: Policy\nmetadata:\n  name: no-rules\n  tenant: t1\nspec: {}\n")

	_, err := LoadFile(filepath.Join(dir, "invalid.yaml"))
	if err == nil {
		t.Fatal("LoadFile on an invalid policy should fail")
	}
	var fileErr *PolicyFileError
	if !errors.As(err, &fileErr) {
		t.Fatalf("error = %T, want *PolicyFileError", err)
	}
	var invalid *InvalidPolicyError
	if !errors.As(err, &invalid) {
		t.Errorf("PolicyFileError should wrap *InvalidPolicyError, got %v", err)
	}
}

func TestLoadFile_Undecodable(t *testing.T) {
	for name, content := range map[string]string{
		"broken yaml":     "apiVersion: [\n",
		"wrong type":      "apiVersion: abac.qrdb.automatethethings.com/v1\nspec: [1]\n",
		"scalar document": "policy\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "p.yaml")
			writePolicy(t, dir, "p.yaml", content)
			_, err := LoadFile(path)
			var fileErr *PolicyFileError
			if !errors.As(err, &fileErr) {
				t.Fatalf("error = %v, want *PolicyFileError", err)
			}
			if fileErr.Path != path || fileErr.Err == nil {
				t.Errorf("error names path %q and cause %v", fileErr.Path, fileErr.Err)
			}
		})
	}
}

func TestLoadFile_Missing(t *testing.T) {
	_, err := LoadFile("/nonexistent/policy.yaml")
	if err == nil {
		t.Fatal("LoadFile on a missing file should fail")
	}
	var fileErr *PolicyFileError
	if !errors.As(err, &fileErr) {
		t.Errorf("error = %T, want *PolicyFileError", err)
	}
}

func TestLoadFile_SkipsEmptyDocuments(t *testing.T) {
	dir := t.TempDir()
	writePolicy(t, dir, "trailing.yaml",
		"apiVersion: abac.qrdb.automatethethings.com/v1\nkind: Policy\nmetadata:\n  name: only\n  tenant: t1\nspec:\n  rules:\n    - name: r1\n      effect: allow\n      actions: [\"read\"]\n      resources: [\"/x/**\"]\n---\n")

	policies, err := LoadFile(filepath.Join(dir, "trailing.yaml"))
	if err != nil {
		t.Fatalf("LoadFile() error = %v", err)
	}
	if len(policies) != 1 {
		t.Errorf("loaded %d policies, want 1 (empty trailing doc skipped)", len(policies))
	}
}

func TestPolicyValidate(t *testing.T) {
	valid := func() *Policy {
		return &Policy{
			APIVersion: "abac.qrdb.automatethethings.com/v1",
			Kind:       PolicyKind,
			Metadata:   PolicyMetadata{Name: "p", Tenant: "t"},
			Spec: PolicySpec{
				Rules: []Rule{{Name: "r", Effect: EffectAllow, Actions: []string{"read"}, Resources: []string{"/x"}}},
			},
		}
	}

	tests := []struct {
		name    string
		mutate  func(*Policy)
		wantErr bool
	}{
		{name: "valid", mutate: func(*Policy) {}, wantErr: false},
		{name: "missing apiVersion", mutate: func(p *Policy) { p.APIVersion = "" }, wantErr: true},
		{name: "wrong kind", mutate: func(p *Policy) { p.Kind = "Role" }, wantErr: true},
		{name: "missing name", mutate: func(p *Policy) { p.Metadata.Name = "" }, wantErr: true},
		{name: "missing tenant", mutate: func(p *Policy) { p.Metadata.Tenant = "" }, wantErr: true},
		{name: "no rules", mutate: func(p *Policy) { p.Spec.Rules = nil }, wantErr: true},
		{name: "rule missing name", mutate: func(p *Policy) { p.Spec.Rules[0].Name = "" }, wantErr: true},
		{name: "rule bad effect", mutate: func(p *Policy) { p.Spec.Rules[0].Effect = "block" }, wantErr: true},
		{name: "rule no actions", mutate: func(p *Policy) { p.Spec.Rules[0].Actions = nil }, wantErr: true},
		{name: "rule no resources", mutate: func(p *Policy) { p.Spec.Rules[0].Resources = nil }, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := valid()
			tt.mutate(p)
			err := p.Validate()
			if (err != nil) != tt.wantErr {
				t.Errorf("Validate() error = %v, wantErr %v", err, tt.wantErr)
			}
			if err != nil {
				var invalid *InvalidPolicyError
				if !errors.As(err, &invalid) {
					t.Errorf("error = %T, want *InvalidPolicyError", err)
				}
			}
		})
	}
}

// refusedVersionLines are version lines no policy document may carry: the
// earlier one (spelled in two parts, so a search for it finds no use), none,
// a later version, another domain, and near misses of the needed line.
var refusedVersionLines = map[string]string{
	"earlier domain": "abac." + "qrdb.io/v1",
	"empty":          "",
	"later version":  "abac.qrdb.automatethethings.com/v2",
	"other domain":   "abac.example.com/v1",
	"upper case":     "ABAC.qrdb.automatethethings.com/v1",
	"trailing space": "abac.qrdb.automatethethings.com/v1 ",
}

// assertVersionRefused checks that err is the package's typed refusal and
// names the version line a document needs.
func assertVersionRefused(t *testing.T, err error) {
	t.Helper()
	var invalid *InvalidPolicyError
	if !errors.As(err, &invalid) {
		t.Fatalf("error = %v, want *InvalidPolicyError", err)
	}
	if !strings.Contains(err.Error(), `"abac.qrdb.automatethethings.com/v1"`) {
		t.Errorf("error %q does not name the needed version line", err)
	}
}

// TestPolicyVersionLine_Refused pins that validation, the compiler and the
// file loader each refuse every version line but the one this package reads.
func TestPolicyVersionLine_Refused(t *testing.T) {
	for name, version := range refusedVersionLines {
		t.Run(name, func(t *testing.T) {
			p := &Policy{
				APIVersion: version,
				Kind:       PolicyKind,
				Metadata:   PolicyMetadata{Name: "p", Tenant: "t"},
				Spec: PolicySpec{
					Rules: []Rule{{Name: "r", Effect: EffectAllow, Actions: []string{"read"}, Resources: []string{"/x"}}},
				},
			}
			assertVersionRefused(t, p.Validate())

			_, err := NewPolicyCompiler().Compile(p)
			assertVersionRefused(t, err)

			dir := t.TempDir()
			writePolicy(t, dir, "p.yaml", "apiVersion: "+strconv.Quote(version)+"\nkind: Policy\nmetadata:\n  name: p\n  tenant: t\nspec:\n  rules:\n    - name: r\n      effect: deny\n      actions: [\"read\"]\n      resources: [\"/x\"]\n")
			_, err = LoadDir(dir)
			assertVersionRefused(t, err)
		})
	}
}

// TestLoadFile_RefusesRulesWithoutHeader pins that only an empty document is
// skipped: one that holds rules needs its version line.
func TestLoadFile_RefusesRulesWithoutHeader(t *testing.T) {
	dir := t.TempDir()
	writePolicy(t, dir, "p.yaml", "metadata:\n  tenant: t\nspec:\n  rules:\n    - name: r\n      effect: deny\n      actions: [\"read\"]\n      resources: [\"/x\"]\n")
	_, err := LoadFile(filepath.Join(dir, "p.yaml"))
	assertVersionRefused(t, err)
}

func TestLoadFile_RefusesDocumentWithoutKnownKeys(t *testing.T) {
	for name, content := range map[string]string{
		"misspelled keys": "apiversion: v1\nspce:\n  rules:\n    - effect: deny\n",
		"empty mapping":   "{}\n",
		"empty values":    "apiVersion: \"\"\nkind: \"\"\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writePolicy(t, dir, "p.yaml", content)
			_, err := LoadFile(filepath.Join(dir, "p.yaml"))
			assertVersionRefused(t, err)
		})
	}
}

func TestLoadFile_NoDocuments(t *testing.T) {
	for name, content := range map[string]string{
		"empty file":     "",
		"comment only":   "# no policy yet\n",
		"separator only": "---\n---\n",
		"null":           "null\n",
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			writePolicy(t, dir, "p.yaml", content)
			policies, err := LoadFile(filepath.Join(dir, "p.yaml"))
			if err != nil || len(policies) != 0 {
				t.Fatalf("got %d policies, error %v; want none", len(policies), err)
			}
		})
	}
}
