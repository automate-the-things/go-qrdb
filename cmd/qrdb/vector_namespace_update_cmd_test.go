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

//go:build qrdb_vector && !integration

package main

import (
	"errors"
	"strings"
	"testing"
)

func TestVectorCmd_NamespaceUpdate_Success(t *testing.T) {
	out, err := executeVectorCmd(t, "namespace", "update",
		"--namespace", "myns",
		"--index-param", "ef_search=128",
		"--metadata", `{"owner":"search"}`,
	)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if !strings.Contains(out, "Requires rebuild:") {
		t.Fatalf("output = %q, want the rebuild flag", out)
	}
}

func TestVectorCmd_NamespaceUpdate_OutputFormats(t *testing.T) {
	for _, format := range []string{"json", "yaml"} {
		t.Run(format, func(t *testing.T) {
			if _, err := executeVectorCmdWithFormat(t, format, "namespace", "update", "--namespace", "myns"); err != nil {
				t.Fatalf("expected no error, got: %v", err)
			}
		})
	}
}

func TestVectorCmd_NamespaceUpdate_MissingNamespace(t *testing.T) {
	if _, err := executeVectorCmd(t, "namespace", "update", "--index-param", "ef_search=128"); err == nil {
		t.Fatal("expected error for missing --namespace flag")
	}
}

func TestVectorCmd_NamespaceUpdate_InvalidMetadata(t *testing.T) {
	_, err := executeVectorCmd(t, "namespace", "update", "--namespace", "myns", "--metadata", "not-json")
	if _, ok := errors.AsType[*JSONParseError](err); !ok {
		t.Fatalf("err = %v (%T), want *JSONParseError", err, err)
	}
}
