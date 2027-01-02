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

//go:build qrdb_vlog

package main

import (
	"bytes"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/embedded"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// newTestVlogBinding returns a VlogBinding over an embedded transport with a
// working log service.
func newTestVlogBinding(t *testing.T) *VlogBinding {
	t.Helper()
	conn := newTestConnectionBinding(t, &noopKVService{}, newMockAdminService(),
		embedded.WithLogService(servicetest.NewLogService(t)))
	return NewVlogBinding(testLogger(t), conn)
}

// TestVlogBinding_Lifecycle drives a log through every VlogBinding method.
func TestVlogBinding_Lifecycle(t *testing.T) {
	b := newTestVlogBinding(t)
	w := servicetest.NewCosigner(t, "w1.example.com")

	created, err := b.Create("", &vlogwire.CreateRequest{
		Log:               "events",
		Origin:            "example.com/events",
		AllowExpireBodies: true,
		SigningKeyType:    vlog.SignatureEd25519,
		Cosigners:         []vlog.CosignerKey{w.Key},
		CosignThreshold:   1,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Log != "events" || created.Key == nil || len(created.Key.PublicKey) == 0 {
		t.Fatalf("Create = %+v; want log events with a head key", created)
	}

	list, err := b.List("")
	if err != nil || len(list.Logs) != 1 || list.Logs[0] != "events" {
		t.Fatalf("List = %+v, %v; want [events]", list, err)
	}

	appended, err := b.Append("", &vlogwire.AppendRequest{Log: "events", Entries: [][]byte{[]byte("a"), []byte("b"), []byte("c")}})
	if err != nil || appended.FirstIndex != 0 || appended.Count != 3 {
		t.Fatalf("Append = %+v, %v; want first 0 count 3", appended, err)
	}

	got, err := b.Get("", &vlogwire.GetRequest{Log: "events", From: 1, Limit: 2})
	if err != nil || len(got.Entries) != 2 || !bytes.Equal(got.Entries[0].Body, []byte("b")) {
		t.Fatalf("Get = %+v, %v; want entries b, c", got, err)
	}

	head, err := b.Head("", &vlogwire.HeadRequest{Log: "events"})
	if err != nil || head.Size != 3 || len(head.Root) == 0 {
		t.Fatalf("Head = %+v, %v; want size 3 with a root", head, err)
	}

	inc, err := b.ProveInclusion("", &vlogwire.InclusionRequest{Log: "events", Index: 1, Size: 3})
	if err != nil || inc.Index != 1 || inc.Size != 3 || len(inc.Hashes) == 0 {
		t.Fatalf("ProveInclusion = %+v, %v; want a proof for leaf 1 of 3", inc, err)
	}

	con, err := b.ProveConsistency("", &vlogwire.ConsistencyRequest{Log: "events", Size1: 1, Size2: 3})
	if err != nil || con.Size1 != 1 || con.Size2 != 3 || len(con.Hashes) == 0 {
		t.Fatalf("ProveConsistency = %+v, %v; want a proof from 1 to 3", con, err)
	}

	signed, err := b.SignHead("", &vlogwire.LogRequest{Log: "events"})
	if err != nil || signed.Head.Size != 3 || len(signed.Checkpoint) == 0 {
		t.Fatalf("SignHead = %+v, %v; want a signed head of size 3 and a checkpoint", signed, err)
	}

	cosigned := w.Cosign(t, "example.com/events", vlog.HeadKey{Version: created.Key.Version, PublicKey: created.Key.PublicKey}, signed.Checkpoint)
	added, err := b.AddCosignatures("", &vlogwire.AddCosignaturesRequest{Log: "events", Checkpoint: cosigned})
	if err != nil || !bytes.Equal(added.Checkpoint, cosigned) || !added.Report.Cosigned {
		t.Fatalf("AddCosignatures = %+v, %v; want the cosigned checkpoint", added, err)
	}

	rotated, err := b.RotateKey("", &vlogwire.RotateKeyRequest{Log: "events", SigningKeyType: vlog.SignatureEd25519})
	if err != nil || rotated.Key.Version <= created.Key.Version {
		t.Fatalf("RotateKey = %+v, %v; want a version above %d", rotated, err, created.Key.Version)
	}

	expired, err := b.ExpireBodies("", &vlogwire.ExpireRequest{Log: "events", Cutoff: 2})
	if err != nil || expired.Expired != 2 {
		t.Fatalf("ExpireBodies = %+v, %v; want 2 expired", expired, err)
	}
}

// TestVlogBinding_ServiceError returns the service's error for a log that
// does not exist.
func TestVlogBinding_ServiceError(t *testing.T) {
	b := newTestVlogBinding(t)
	if _, err := b.Head("", &vlogwire.HeadRequest{Log: "missing"}); err == nil {
		t.Fatal("Head of a missing log succeeded")
	}
}
