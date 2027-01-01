// SPDX-License-Identifier: AGPL-3.0-or-later OR LicenseRef-Commercial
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

package vlogtest

import (
	"bytes"
	"context"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service/servicetest"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport/vlogwire"
)

// runCosign creates a log two parties must cosign, hands in their lines one
// at a time, and requires every head to report what is stored: short of the
// threshold after one, met after both, and still answered as the newest
// cosigned checkpoint once a later one has no cosignature.
func runCosign(ctx context.Context, t *testing.T, c transport.VlogClient) {
	t.Helper()
	const log = "cosigned"
	w1, w2 := servicetest.NewCosigner(t, "w1.example.com"), servicetest.NewCosigner(t, "w2.example.com")
	created, err := c.VlogCreate(ctx, &vlogwire.CreateRequest{
		Log: log, Origin: servicetest.LogOrigin, SigningKeyType: vlog.SignatureEd25519,
		Cosigners: []vlog.CosignerKey{w1.Key, w2.Key}, CosignThreshold: 2,
	})
	if err != nil {
		t.Fatalf("VlogCreate with cosigners: %v", err)
	}
	key := vlog.HeadKey{Version: created.Key.Version, PublicKey: created.Key.PublicKey}

	sign := func(entry string) *vlogwire.SignHeadResult {
		t.Helper()
		if _, err := c.VlogAppend(ctx, &vlogwire.AppendRequest{Log: log, Entries: [][]byte{[]byte(entry)}}); err != nil {
			t.Fatalf("VlogAppend: %v", err)
		}
		signed, err := c.VlogSignHead(ctx, &vlogwire.LogRequest{Log: log})
		if err != nil {
			t.Fatalf("VlogSignHead: %v", err)
		}
		return signed
	}
	// requireHead requires the head, cosigned or not, to carry checkpoint
	// and a report equal to want.
	requireHead := func(cosigned bool, checkpoint []byte, want vlogwire.CosignReport) {
		t.Helper()
		head, err := c.VlogHead(ctx, &vlogwire.HeadRequest{Log: log, Cosigned: cosigned})
		if err != nil {
			t.Fatalf("VlogHead, cosigned %v: %v", cosigned, err)
		}
		if !bytes.Equal(head.Checkpoint, checkpoint) || head.CheckpointSize != want.Size || head.Report == nil || !reflect.DeepEqual(*head.Report, want) {
			t.Fatalf("VlogHead, cosigned %v = %+v, report %+v; want %q with %+v", cosigned, head, head.Report, checkpoint, want)
		}
	}

	first := sign("a")
	requireHead(false, first.Checkpoint, vlogwire.CosignReport{Size: 1, Root: first.Head.Root, Threshold: 2, Cosignatures: []vlogwire.Cosignature{}})

	add := func(note []byte) *vlogwire.AddCosignaturesResult {
		t.Helper()
		added, err := c.VlogAddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{Log: log, Checkpoint: note})
		if err != nil {
			t.Fatalf("VlogAddCosignatures: %v", err)
		}
		return added
	}
	one := add(w1.Cosign(t, servicetest.LogOrigin, key, first.Checkpoint))
	if one.Report.Cosigned || len(one.Report.Cosignatures) != 1 || one.Report.Cosignatures[0].Cosigner != w1.Key.Name || one.Report.Cosignatures[0].Timestamp == 0 {
		t.Fatalf("report after one of two = %+v, want w1's line below the threshold", one.Report)
	}
	requireHead(false, one.Checkpoint, one.Report)
	pending, err := c.VlogHead(ctx, &vlogwire.HeadRequest{Log: log, Cosigned: true})
	if err != nil || len(pending.Checkpoint) != 0 || pending.Report == nil || pending.Report.Cosigned || pending.Report.Threshold != 2 {
		t.Fatalf("cosigned VlogHead below the threshold = %+v, %v; want no checkpoint, and a report short of 2", pending, err)
	}

	both := add(w2.Cosign(t, servicetest.LogOrigin, key, first.Checkpoint))
	if !both.Report.Cosigned || len(both.Report.Cosignatures) != 2 {
		t.Fatalf("report after both = %+v, want cosigned", both.Report)
	}
	requireHead(false, both.Checkpoint, both.Report)

	second := sign("b")
	requireHead(false, second.Checkpoint, vlogwire.CosignReport{Size: 2, Root: second.Head.Root, Threshold: 2, Cosignatures: []vlogwire.Cosignature{}})
	requireHead(true, both.Checkpoint, both.Report)

	// A line under a configured name that another key made is refused, and
	// what is stored does not move.
	forged := servicetest.NewCosigner(t, w1.Key.Name)
	if added, err := c.VlogAddCosignatures(ctx, &vlogwire.AddCosignaturesRequest{Log: log, Checkpoint: forged.Cosign(t, servicetest.LogOrigin, key, second.Checkpoint)}); err == nil {
		t.Fatalf("VlogAddCosignatures of a forged line = %+v, want it refused", added)
	}
	requireHead(false, second.Checkpoint, vlogwire.CosignReport{Size: 2, Root: second.Head.Root, Threshold: 2, Cosignatures: []vlogwire.Cosignature{}})
}
