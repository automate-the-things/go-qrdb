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

//go:build !integration

package main

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/auth/authtest"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestCredentialRewrapKeyCmd(t *testing.T) {
	keys := &authtest.CredentialKeys{}
	out, err := executeCredCmd(t, keys, "credential", "rewrap-key")
	if err != nil || keys.Calls() != 1 {
		t.Fatalf("rewrap-key = %v after %d calls, want one served call", err, keys.Calls())
	}
	if !strings.Contains(out, "rewrapped") {
		t.Fatalf("output %q does not report the rewrap", out)
	}
	if _, err := executeCredCmd(t, keys, "credential", "rewrap-key", "kms"); err == nil || keys.Calls() != 1 {
		t.Fatalf("rewrap-key with an argument = %v after %d calls, want a refusal", err, keys.Calls())
	}
}

func TestCredentialKeyStatusCmd(t *testing.T) {
	out, err := executeCredCmd(t, &authtest.CredentialKeys{}, "credential", "key-status")
	if err != nil {
		t.Fatalf("key-status: %v", err)
	}
	var rows [][]string
	for line := range strings.Lines(out) {
		rows = append(rows, strings.Fields(line))
	}
	want := [][]string{
		{"REPLICA", "TENANT", "WRAPPER", "WRAPPED", "AT"},
		{"1", "-", "software", "2026-01-02T03:04:05Z"},
		{"2", "acme", "kms", "2026-02-03T04:05:06Z"},
	}
	if !reflect.DeepEqual(rows, want) {
		t.Fatalf("table = %v, want %v", rows, want)
	}

	out, err = executeCredCmd(t, &authtest.CredentialKeys{}, "credential", "key-status", "--output", "json")
	if err != nil {
		t.Fatalf("key-status as JSON: %v", err)
	}
	var got transport.CredentialKeyStatusResponse
	if err := json.Unmarshal([]byte(out), &got); err != nil {
		t.Fatalf("decode %q: %v", out, err)
	}
	if len(got.Wrappings) != 2 || got.Wrappings[1].Wrapper != "kms" || got.Wrappings[1].ReplicaID != 2 {
		t.Fatalf("JSON status = %+v", got)
	}

	out, err = executeCredCmd(t, &authtest.CredentialKeys{}, "credential", "key-status", "--output", "yaml")
	if err != nil || !strings.Contains(out, "software") {
		t.Fatalf("key-status as YAML = %q, %v", out, err)
	}
}

func TestCredentialKeyCmds_Errors(t *testing.T) {
	for _, verb := range []string{"rewrap-key", "key-status"} {
		if _, err := executeCredCmd(t, &authtest.CredentialKeys{Err: credentials.ErrDataKeyUnavailable}, "credential", verb); !errors.Is(err, credentials.ErrDataKeyUnavailable) {
			t.Fatalf("%s = %v, want the service's error", verb, err)
		}
		if _, err := executeCredCmd(t, newMockCredSvc(), "credential", verb); !errors.Is(err, credentials.ErrStrategyNotSupported) {
			t.Fatalf("%s without the verbs = %v, want ErrStrategyNotSupported", verb, err)
		}
	}
}
