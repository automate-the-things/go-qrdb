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
	"errors"
	"regexp"
	"strings"
	"testing"
)

func TestValidateClusterJoinFlags_EnabledWithoutSealRefused(t *testing.T) {
	f := resolveWithArgs(t, "--cluster-join-enabled")
	// qrdbconfig.DefaultConfig's Seal.Enabled defaults to true (go-qrdb#548:
	// `qrdb init` needs the system barrier up even under strategy "none",
	// since the bootstrap admin's certificate binding depends on it), so
	// "no seal configured" must be set explicitly here rather than relied
	// on as resolveWithArgs' implicit default.
	f.sealConfig.Enabled = false

	err := validateClusterJoinFlags(f)
	var sealErr *ClusterJoinRequiresSealError
	if !errors.As(err, &sealErr) {
		t.Fatalf("validateClusterJoinFlags with no seal configured = %v, want *ClusterJoinRequiresSealError", err)
	}
}

func TestValidateClusterJoinFlags_EnabledWithSealOK(t *testing.T) {
	f := resolveWithArgs(t, "--cluster-join-enabled")
	f.sealConfig.Enabled = true

	if err := validateClusterJoinFlags(f); err != nil {
		t.Fatalf("validateClusterJoinFlags with seal configured = %v, want nil", err)
	}
}

func TestValidateClusterJoinFlags_DisabledNeedsNoSeal(t *testing.T) {
	f := resolveWithArgs(t)

	if err := validateClusterJoinFlags(f); err != nil {
		t.Fatalf("validateClusterJoinFlags with cluster join disabled = %v, want nil", err)
	}
}

func TestValidateClusterJoinFlags_HTTPJoinURLRefused(t *testing.T) {
	f := resolveWithArgs(t, "--bootstrap-join-url", "http://member1.example.com:8443")

	err := validateClusterJoinFlags(f)
	var httpsErr *JoinHTTPURLRequiresHTTPSError
	if !errors.As(err, &httpsErr) {
		t.Fatalf("validateClusterJoinFlags with an http:// join URL = %v, want *JoinHTTPURLRequiresHTTPSError", err)
	}
}

func TestValidateClusterJoinFlags_HTTPSJoinURLOK(t *testing.T) {
	f := resolveWithArgs(t, "--bootstrap-join-url", "https://member1.example.com:8443")

	if err := validateClusterJoinFlags(f); err != nil {
		t.Fatalf("validateClusterJoinFlags with an https:// join URL = %v, want nil", err)
	}
}

func TestClusterJoinRequiresSealError_ErrorString(t *testing.T) {
	err := &ClusterJoinRequiresSealError{}
	if err.Error() == "" {
		t.Fatal("ClusterJoinRequiresSealError.Error() is empty")
	}
}

// TestClusterJoinRequiresSealError_NamesOnlyDefinedFlags holds the message to
// settings an operator can set: every flag it names is one `qrdbd start`
// defines, and the seal setting is named by its configuration key.
func TestClusterJoinRequiresSealError_NamesOnlyDefinedFlags(t *testing.T) {
	msg := (&ClusterJoinRequiresSealError{}).Error()
	cmd, _ := newStartCmdWithFlags()

	named := regexp.MustCompile(`--([a-z0-9][a-z0-9-]*)`).FindAllStringSubmatch(msg, -1)
	if len(named) == 0 {
		t.Fatalf("message names no flag: %q", msg)
	}
	for _, m := range named {
		if cmd.Flags().Lookup(m[1]) == nil {
			t.Errorf("message names --%s, which qrdbd start does not define: %q", m[1], msg)
		}
	}
	if !strings.Contains(msg, "seal.enabled") {
		t.Errorf("message does not name seal.enabled: %q", msg)
	}
}

func TestJoinHTTPURLRequiresHTTPSError_ErrorString(t *testing.T) {
	err := &JoinHTTPURLRequiresHTTPSError{URL: "http://x"}
	if err.Error() == "" {
		t.Fatal("JoinHTTPURLRequiresHTTPSError.Error() is empty")
	}
}
