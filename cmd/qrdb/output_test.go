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

package main

import (
	"bytes"
	"testing"
)

// TestPrintYAML_OutputUnchanged pins the CLI YAML output byte for byte for a
// nested map (keys sorted, four-space indent) and a struct with yaml tags.
func TestPrintYAML_OutputUnchanged(t *testing.T) {
	type entry struct {
		Name    string            `yaml:"name"`
		Count   int               `yaml:"count"`
		Enabled bool              `yaml:"enabled"`
		Tags    []string          `yaml:"tags,omitempty"`
		Labels  map[string]string `yaml:"labels,omitempty"`
		Skipped string            `yaml:"-"`
	}
	cases := []struct {
		name string
		in   any
		want string
	}{
		{
			name: "nested map",
			in: map[string]any{
				"zeta":  1,
				"alpha": map[string]any{"b": "two", "a": []any{"x", 2, true}},
				"empty": nil,
			},
			want: "alpha:\n    a:\n        - x\n        - 2\n        - true\n    b: two\nempty: null\nzeta: 1\n",
		},
		{
			name: "struct with yaml tags",
			in: entry{
				Name:    "docs",
				Count:   3,
				Enabled: true,
				Tags:    []string{"a", "b"},
				Labels:  map[string]string{"env": "test", "app": "qrdb"},
				Skipped: "hidden",
			},
			want: "name: docs\ncount: 3\nenabled: true\ntags:\n    - a\n    - b\nlabels:\n    app: qrdb\n    env: test\n",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			prev := outputWriter
			outputWriter = &buf
			t.Cleanup(func() { outputWriter = prev })
			if err := printYAML(tc.in); err != nil {
				t.Fatalf("printYAML error = %v", err)
			}
			if buf.String() != tc.want {
				t.Fatalf("printYAML output changed:\n got %q\nwant %q", buf.String(), tc.want)
			}
		})
	}
}
