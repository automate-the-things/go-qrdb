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

//go:build codec_json && raft && qrdb_ts && qrdb_vector && qrdb_mysql && qrdb_pgsql && qrdb_etcd

package mcp

import (
	"context"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/user"
)

// suffixedTimestamps are Internet Extended Date/Time Format strings: an RFC 3339
// timestamp with the suffix RFC 9557 section 4.1 adds. No qrdb input takes the
// format, and a suffix that was dropped instead of refused would lose a tag the
// writer marked critical with "!", which section 3.3 forbids.
var suffixedTimestamps = []string{
	"2026-01-01T00:00:00Z[Europe/Paris]",
	"2026-01-01T00:00:00+01:00[+01:00]",
	"2026-01-01T00:00:00Z[u-ca=hebrew]",
	"2026-01-01T00:00:00Z[!u-ca=hebrew]",
	"2026-01-01T00:00:00Z[!Europe/Paris][_foo=bar]",
}

func TestAuditTool_RefusesATimestampSuffix(t *testing.T) {
	query := handleAuditQuery(newMockAuditLogger(), nil)
	refused := func(param, value string) bool {
		t.Helper()
		result, err := query(context.Background(), buildCallToolRequest(t, "qrdb_audit_query", map[string]any{param: value}))
		if err != nil {
			t.Fatalf("%s=%s: %v", param, value, err)
		}
		return result.IsError
	}
	for _, param := range []string{"from", "to"} {
		for _, value := range suffixedTimestamps {
			if !refused(param, value) {
				t.Errorf("%s=%s was accepted", param, value)
			}
			if plain, _, _ := strings.Cut(value, "["); refused(param, plain) {
				t.Errorf("%s=%s was refused", param, plain)
			}
		}
	}
}

func TestUserUpdateTool_RefusesALastAuthSuffix(t *testing.T) {
	updates := 0
	update := handleUserUpdate(&mockUserService{
		updateUserFn: func(context.Context, *user.UpdateUserRequest) (*user.User, error) {
			updates++
			return &user.User{ID: 1001}, nil
		},
	}, nil, nil, nil)
	for _, value := range suffixedTimestamps {
		result, err := update(context.Background(), makeReq(map[string]any{"id": "1001", "last_auth": value}))
		if err != nil {
			t.Fatalf("last_auth %s: %v", value, err)
		}
		if !result.IsError {
			t.Errorf("last_auth %s was accepted", value)
		}
	}
	if updates != 0 {
		t.Errorf("%d updates reached the service with a suffixed timestamp", updates)
	}

	result, err := update(context.Background(), makeReq(map[string]any{"id": "1001", "last_auth": "2026-01-01T00:00:00+01:00"}))
	if err != nil {
		t.Fatal(err)
	}
	if result.IsError || updates != 1 {
		t.Errorf("last_auth without a suffix: refused %t and %d updates, want false and 1", result.IsError, updates)
	}
}
