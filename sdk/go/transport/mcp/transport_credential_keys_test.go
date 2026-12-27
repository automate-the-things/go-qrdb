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

package mcp

import (
	"context"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

func TestCredentialKeys_Tools(t *testing.T) {
	const rewrapTool, statusTool = "qrdb_credential_rewrap_key", "qrdb_credential_key_status"
	rec := &lifecycleToolRecorder{reply: `{"wrappings":[{"replica_id":2,"tenant_id":"acme","wrapper":"kms","created_at":"2026-01-02T03:04:05Z"}]}`}
	tr := connectToolRecorder(t, rec, rewrapTool, statusTool)
	if err := tr.RewrapCredentialKey(context.Background()); err != nil {
		t.Fatalf("rewrap: %v", err)
	}
	if tool, args := rec.last(); tool != rewrapTool || len(args) != 0 {
		t.Fatalf("rewrap called %s with %v", tool, args)
	}
	got, err := tr.CredentialKeyStatus(context.Background())
	if err != nil {
		t.Fatalf("key status: %v", err)
	}
	if tool, args := rec.last(); tool != statusTool || len(args) != 0 {
		t.Fatalf("key status called %s with %v", tool, args)
	}
	want := &transport.CredentialKeyStatusResponse{Wrappings: []transport.CredentialKeyWrapping{
		{ReplicaID: 2, TenantID: "acme", Wrapper: "kms", CreatedAt: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("key status = %+v, want %+v", got, want)
	}

	for _, bad := range []*lifecycleToolRecorder{{toolFail: "refused"}, {reply: "not json"}} {
		tr := connectToolRecorder(t, bad, rewrapTool, statusTool)
		if st, err := tr.CredentialKeyStatus(context.Background()); err == nil || st != nil {
			t.Fatalf("key status = %+v, %v; want an error", st, err)
		}
	}
	if err := connectToolRecorder(t, &lifecycleToolRecorder{toolFail: "refused"}, rewrapTool).RewrapCredentialKey(context.Background()); err == nil {
		t.Fatal("rewrap hid the refusal")
	}
}
