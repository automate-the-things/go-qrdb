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

package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
	"github.com/jeremyhahn/go-qrdb/pkg/cluster/featuregate"
	"github.com/jeremyhahn/go-qrdb/pkg/feature"
	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// cosignerPair is a cosigner's private key with the descriptor's record of it.
type cosignerPair struct {
	private ed25519.PrivateKey
	key     vlog.CosignerKey
}

func newCosignerPair(t *testing.T, name string) cosignerPair {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	return cosignerPair{private: priv, key: vlog.CosignerKey{Name: name, Type: vlog.SignatureEd25519, Party: name, PublicKey: pub}}
}

// cosign returns note with p's line, given the descriptor g holds for id.
func (p cosignerPair) cosign(t *testing.T, g *fenceGroup, id vlog.LogID, note []byte) []byte {
	t.Helper()
	desc, err := vlog.ReadDescriptor(g.store, id)
	if err != nil {
		t.Fatalf("ReadDescriptor: %v", err)
	}
	c, err := vlog.NewCosigner(p.key.Name, p.private, *desc, id.String())
	if err != nil {
		t.Fatalf("NewCosigner: %v", err)
	}
	out, err := c.Sign(note, nil, time.Unix(1765584000, 0))
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return out
}

// signedLog creates ref for ctx's tenant with the cosigners ps, appends two
// entries and signs the head; it returns the checkpoint.
func signedLog(t *testing.T, ctx context.Context, svc LogService, ref LogRef, threshold int, ps ...cosignerPair) []byte {
	t.Helper()
	req := &CreateLogRequest{LogRef: ref, Origin: "db.example.com/" + ref.Database, SigningKeyType: vlog.SignatureEd25519, CosignThreshold: threshold}
	for _, p := range ps {
		req.Cosigners = append(req.Cosigners, p.key)
	}
	if _, err := svc.CreateLog(ctx, req); err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("a"), []byte("b")}}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	signed, err := svc.SignHead(ctx, &SignHeadRequest{LogRef: ref})
	if err != nil {
		t.Fatalf("SignHead: %v", err)
	}
	return signed.Checkpoint
}

// storedCheckpoint returns the checkpoint g holds for id at size.
func storedCheckpoint(t *testing.T, g *fenceGroup, id vlog.LogID, size uint64) []byte {
	t.Helper()
	note, err := vlog.ReadCheckpoint(g.store, id, size)
	if err != nil {
		t.Fatalf("ReadCheckpoint: %v", err)
	}
	return note
}

// TestVlogCosignatures_SameOnEveryReplica hands in two cosigners' lines apart
// and applies the proposed commands to a second replica: both hold the same
// bytes, which report the same cosigners.
func TestVlogCosignatures_SameOnEveryReplica(t *testing.T) {
	id := vlog.LogID{TenantID: "acme", Database: testLogRef.Database, Log: testLogRef.Log}
	g, peer := newFenceGroup(t), newFenceGroup(t)
	svc, cmds := newParentGroupLogService(t, g, noDatabases(t), newHSMProvider())
	w1, w2 := newCosignerPair(t, "w1.example.com"), newCosignerPair(t, "w2.example.com")
	note := signedLog(t, acmeCtx(), svc, testLogRef, 2, w1, w2)

	first, err := svc.AddCosignatures(acmeCtx(), &AddCosignaturesRequest{LogRef: testLogRef, Checkpoint: w1.cosign(t, g, id, note)})
	if err != nil {
		t.Fatalf("AddCosignatures of w1: %v", err)
	}
	if first.Report.Cosigned || len(first.Report.Cosignatures) != 1 {
		t.Fatalf("report after one of two = %+v, want one line below the threshold", first.Report)
	}
	second, err := svc.AddCosignatures(acmeCtx(), &AddCosignaturesRequest{LogRef: testLogRef, Checkpoint: w2.cosign(t, g, id, note)})
	if err != nil {
		t.Fatalf("AddCosignatures of w2: %v", err)
	}
	if !second.Report.Cosigned || len(second.Report.Cosignatures) != 2 {
		t.Fatalf("report after both = %+v, want cosigned by two", second.Report)
	}

	apply := peer.host(t)
	for i, cmd := range *cmds {
		res, err := apply.SyncPropose(context.Background(), 1, cmd)
		if err != nil || len(res.Data) != 0 {
			t.Fatalf("replica refused command %d: %q, %v", i, res.Data, err)
		}
	}
	here, there := storedCheckpoint(t, g, id, 2), storedCheckpoint(t, peer, id, 2)
	if !bytes.Equal(here, second.Checkpoint) || !bytes.Equal(there, here) {
		t.Fatalf("stored = %q, replica = %q, answered %q; want one note", here, there, second.Checkpoint)
	}
	desc, err := vlog.ReadDescriptor(peer.store, id)
	if err != nil {
		t.Fatalf("ReadDescriptor on the replica: %v", err)
	}
	if report, err := desc.Cosigned(there); err != nil || !reflect.DeepEqual(report, second.Report) {
		t.Fatalf("replica reports %+v, %v; want %+v", report, err, second.Report)
	}
}

// TestVlogCosignatures_BarrierDatabase stores a cosignature on a log of a
// barrier-enabled database, whose reads go by incarnation.
func TestVlogCosignatures_BarrierDatabase(t *testing.T) {
	g := newFenceGroup(t)
	svc, _, _ := newParentGroupBarrierService(t, t.TempDir(), g, nil)
	ref := LogRef{Database: "secure", Log: "events"}
	id := vlog.LogID{TenantID: "acme", Database: ref.Database, Log: ref.Log}
	w := newCosignerPair(t, "w1.example.com")
	note := signedLog(t, acmeCtx(), svc, ref, 1, w)
	resp, err := svc.AddCosignatures(acmeCtx(), &AddCosignaturesRequest{LogRef: ref, Checkpoint: w.cosign(t, g, id, note)})
	if err != nil || !resp.Report.Cosigned {
		t.Fatalf("AddCosignatures = %+v, %v; want a cosigned checkpoint", resp, err)
	}
}

func TestVlogCosignatures_RefusedUntilTheFeatureIsActive(t *testing.T) {
	w := newCosignerPair(t, "w1.example.com")
	hsm := newHSMProvider()
	plain := vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256, Keys: []vlog.HeadKey{hsmKey(t, hsm, vlog.FirstKeyVersion)}}
	cosigned := plain
	cosigned.Cosigners, cosigned.CosignThreshold = []vlog.CosignerKey{w.key}, 1
	minted := len(hsm.created)

	service := func(desc *vlog.Descriptor) (LogService, *[][]byte) {
		inner, cmds := rotateHost(desc)
		active := map[feature.Feature]bool{}
		for _, f := range featuregate.Supported() {
			active[f] = f != featuregate.VerifiableLogCosignatures
		}
		svc, err := NewLogService(LogServiceConfig{
			Resolver:  &fixedShardResolver{host: &featureHost{mockHost: inner, active: active}, shardID: 4},
			Databases: noDatabases(t),
			Signers:   hsm,
		})
		if err != nil {
			t.Fatalf("NewLogService: %v", err)
		}
		return svc, cmds
	}

	svc, cmds := service(&cosigned)
	note := vlog.CheckpointBody("o", 1, bytes.Repeat([]byte{1}, 32))
	note = append(note, "\n— o AAAAAAA=\n"...)
	for name, write := range map[string]func() error{
		"create with cosigners": func() error {
			_, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: testLogRef, Origin: "o", SigningKeyType: vlog.SignatureEd25519, Cosigners: cosigned.Cosigners, CosignThreshold: 1})
			return err
		},
		"rotate a cosigned log's key": func() error {
			_, err := svc.RotateKey(acmeCtx(), &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureEd25519})
			return err
		},
		"add cosignatures": func() error {
			_, err := svc.AddCosignatures(acmeCtx(), &AddCosignaturesRequest{LogRef: testLogRef, Checkpoint: note})
			return err
		},
	} {
		var inactive *LogFeatureNotActiveError
		if err := write(); !errors.As(err, &inactive) || inactive.Feature != featuregate.VerifiableLogCosignatures || inactive.ShardID != 4 {
			t.Fatalf("%s: err = %v, want LogFeatureNotActiveError for verifiable-log-cosignatures on shard 4", name, err)
		}
	}
	if len(*cmds) != 0 || len(hsm.created) != minted {
		t.Fatalf("refused writes proposed %d commands and minted %d keys", len(*cmds), len(hsm.created)-minted)
	}

	// A log with no cosigners needs nothing of the feature.
	svc, cmds = service(&plain)
	if _, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{LogRef: testLogRef, Origin: "o"}); err != nil {
		t.Fatalf("CreateLog without cosigners: %v", err)
	}
	if _, err := svc.RotateKey(acmeCtx(), &RotateKeyRequest{LogRef: testLogRef, SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("RotateKey without cosigners: %v", err)
	}
	if len(*cmds) != 2 {
		t.Fatalf("proposed %d commands, want 2", len(*cmds))
	}
}

// TestVlogCosignatures_AuditInstance signs the head of the tenant's audit
// instance, which has no cosigners: a line is refused before the propose and
// the checkpoint stays as signed.
func TestVlogCosignatures_AuditInstance(t *testing.T) {
	g := newFenceGroup(t)
	event, err := json.Marshal(fixedAuditEvent("acme"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := audit.ChainOn(g.logs).AppendToInstance(g.store, "acme", [][]byte{event}); err != nil {
		t.Fatalf("AppendToInstance: %v", err)
	}
	svc, cmds := newParentGroupLogService(t, g, noDatabases(t), newHSMProvider())
	ref := LogRef{Database: vlog.AuditDatabase, Log: vlog.AuditLog}
	if _, err := svc.RotateKey(acmeCtx(), &RotateKeyRequest{LogRef: ref, SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("RotateKey: %v", err)
	}
	signed, err := svc.SignHead(acmeCtx(), &SignHeadRequest{LogRef: ref})
	if err != nil {
		t.Fatalf("SignHead: %v", err)
	}
	proposed := len(*cmds)

	id := vlog.AuditLogID("acme")
	w := newCosignerPair(t, "w1.example.com")
	_, err = svc.AddCosignatures(acmeCtx(), &AddCosignaturesRequest{LogRef: ref, Checkpoint: w.cosign(t, g, id, signed.Checkpoint)})
	var unknown *vlog.UnknownCosignerError
	if !errors.As(err, &unknown) || unknown.Cosigner != w.key.Name {
		t.Fatalf("err = %v, want UnknownCosignerError of %s", err, w.key.Name)
	}
	if len(*cmds) != proposed {
		t.Fatal("a refused cosignature was proposed")
	}
	if got := storedCheckpoint(t, g, id, signed.Head.Size); !bytes.Equal(got, signed.Checkpoint) {
		t.Fatalf("stored checkpoint = %q, want it as signed", got)
	}
}

// TestVlogCosignatures_Refusals pins that nothing is proposed for a note that
// does not verify, names no stored checkpoint or is another tenant's to sign.
func TestVlogCosignatures_Refusals(t *testing.T) {
	id := vlog.LogID{TenantID: "acme", Database: testLogRef.Database, Log: testLogRef.Log}
	g := newFenceGroup(t)
	svc, cmds := newParentGroupLogService(t, g, noDatabases(t), newHSMProvider())
	w := newCosignerPair(t, "w1.example.com")
	note := signedLog(t, acmeCtx(), svc, testLogRef, 1, w)
	proposed := len(*cmds)

	// The cosigner's own line with one base64 digit of its signature changed.
	forged := w.cosign(t, g, id, note)
	digit := &forged[len(forged)-20]
	if *digit == 'A' {
		*digit = 'B'
	} else {
		*digit = 'A'
	}

	add := func(ref LogRef, note []byte) error {
		_, err := svc.AddCosignatures(acmeCtx(), &AddCosignaturesRequest{LogRef: ref, Checkpoint: note})
		return err
	}
	if err := add(testLogRef, forged); !errors.As(err, new(*vlog.CosignatureError)) {
		t.Errorf("forged line: err = %v, want CosignatureError", err)
	}
	if err := add(testLogRef, []byte("hello")); !errors.As(err, new(*vlog.InvalidCosignedNoteError)) {
		t.Errorf("not a note: err = %v, want InvalidCosignedNoteError", err)
	}
	if err := add(testLogRef, bytes.Replace(note, []byte("\n2\n"), []byte("\n1\n"), 1)); !errors.As(err, new(*vlog.CheckpointNotFoundError)) {
		t.Errorf("size with no checkpoint: err = %v, want CheckpointNotFoundError", err)
	}
	if err := add(LogRef{Database: "ledger", Log: "absent"}, note); !errors.As(err, new(*vlog.LogNotFoundError)) {
		t.Errorf("absent log: err = %v, want LogNotFoundError", err)
	}
	if err := add(LogRef{TenantID: "globex", Database: "ledger", Log: "events"}, note); !errors.As(err, new(*tenant.CrossTenantDeniedError)) {
		t.Errorf("another tenant's log: err = %v, want CrossTenantDeniedError", err)
	}
	if len(*cmds) != proposed {
		t.Fatalf("refused notes proposed %d commands", len(*cmds)-proposed)
	}
}

// TestVlogCosignatures_SecondTenant hands in a note that verifies for acme's
// log as a caller of globex. Naming acme is refused, a reference without a
// tenant is globex's own log, and globex's log of the same name, origin and
// text takes the line without a change to acme's.
func TestVlogCosignatures_SecondTenant(t *testing.T) {
	acmeID := vlog.LogID{TenantID: "acme", Database: testLogRef.Database, Log: testLogRef.Log}
	globexID := acmeID
	globexID.TenantID = "globex"
	globex := tenant.WithTenantID(context.Background(), "globex")
	g := newFenceGroup(t)
	svc, cmds := newParentGroupLogService(t, g, noDatabases(t), newHSMProvider())
	w := newCosignerPair(t, "w1.example.com")
	bare := signedLog(t, acmeCtx(), svc, testLogRef, 1, w)
	cosigned := w.cosign(t, g, acmeID, bare)
	proposed := len(*cmds)

	named := testLogRef
	named.TenantID = "acme"
	_, err := svc.AddCosignatures(globex, &AddCosignaturesRequest{LogRef: named, Checkpoint: cosigned})
	if !errors.As(err, new(*tenant.CrossTenantDeniedError)) {
		t.Fatalf("globex naming acme's log: err = %v, want CrossTenantDeniedError", err)
	}
	_, err = svc.AddCosignatures(globex, &AddCosignaturesRequest{LogRef: testLogRef, Checkpoint: cosigned})
	var absent *vlog.LogNotFoundError
	if !errors.As(err, &absent) || absent.ID != globexID {
		t.Fatalf("globex with no log of the name: err = %v, want LogNotFoundError of %v", err, globexID)
	}
	if len(*cmds) != proposed {
		t.Fatalf("refused notes proposed %d commands", len(*cmds)-proposed)
	}

	own := w.cosign(t, g, globexID, signedLog(t, globex, svc, testLogRef, 1, w))
	resp, err := svc.AddCosignatures(globex, &AddCosignaturesRequest{LogRef: testLogRef, Checkpoint: own})
	if err != nil || !resp.Report.Cosigned {
		t.Fatalf("AddCosignatures to globex's log = %+v, %v; want a cosigned checkpoint", resp, err)
	}
	if got := storedCheckpoint(t, g, globexID, 2); !bytes.Equal(got, own) {
		t.Fatalf("globex's checkpoint = %q, want %q", got, own)
	}
	if got := storedCheckpoint(t, g, acmeID, 2); !bytes.Equal(got, bare) {
		t.Fatalf("acme's checkpoint = %q, want it as signed", got)
	}
}

// TestVlogHead_ReportsTheCosignatures reads a head through the service before
// and after its cosigner signs, as the latest and as the cosigned one.
func TestVlogHead_ReportsTheCosignatures(t *testing.T) {
	id := vlog.LogID{TenantID: "acme", Database: testLogRef.Database, Log: testLogRef.Log}
	g := newFenceGroup(t)
	svc, _ := newParentGroupLogService(t, g, noDatabases(t), newHSMProvider())
	w := newCosignerPair(t, "w1.example.com")
	note := signedLog(t, acmeCtx(), svc, testLogRef, 1, w)

	head := func(cosigned bool) *HeadResponse {
		t.Helper()
		resp, err := svc.Head(acmeCtx(), &HeadRequest{LogRef: testLogRef, Cosigned: cosigned})
		if err != nil {
			t.Fatalf("Head, cosigned %v: %v", cosigned, err)
		}
		return resp
	}
	if h := head(false); !bytes.Equal(h.Head.Checkpoint, note) || h.Report == nil || h.Report.Cosigned || h.Report.Threshold != 1 {
		t.Fatalf("head = %+v, report %+v; want the bare checkpoint, short of 1", h.Head, h.Report)
	}
	if h := head(true); h.Head.Checkpoint != nil {
		t.Fatalf("cosigned head = %+v, want no checkpoint yet", h.Head)
	}
	added, err := svc.AddCosignatures(acmeCtx(), &AddCosignaturesRequest{LogRef: testLogRef, Checkpoint: w.cosign(t, g, id, note)})
	if err != nil {
		t.Fatalf("AddCosignatures: %v", err)
	}
	for _, cosigned := range []bool{false, true} {
		h := head(cosigned)
		if !bytes.Equal(h.Head.Checkpoint, added.Checkpoint) || h.Report == nil || !reflect.DeepEqual(*h.Report, added.Report) {
			t.Fatalf("head, cosigned %v = %+v, report %+v; want what AddCosignatures answered", cosigned, h.Head, h.Report)
		}
	}
}

// TestLogService_CreateLog_InvalidCosignersMintNoKey pins that a descriptor
// the apply would refuse is refused before the provider creates a key.
func TestLogService_CreateLog_InvalidCosignersMintNoKey(t *testing.T) {
	hsm := newHSMProvider()
	svc, cmds := newParentGroupLogService(t, newFenceGroup(t), noDatabases(t), hsm)
	_, err := svc.CreateLog(acmeCtx(), &CreateLogRequest{
		LogRef: testLogRef, Origin: "o", SigningKeyType: vlog.SignatureEd25519,
		Cosigners: []vlog.CosignerKey{newCosignerPair(t, "w1.example.com").key}, CosignThreshold: 2,
	})
	if !errors.As(err, new(*vlog.InvalidDescriptorError)) {
		t.Fatalf("err = %v, want InvalidDescriptorError", err)
	}
	if len(hsm.created) != 0 || len(*cmds) != 0 {
		t.Fatalf("an invalid create minted %d keys and proposed %d commands", len(hsm.created), len(*cmds))
	}
}

// TestVlogCosignatures_ProposesTheNote pins the command the verb sends.
func TestVlogCosignatures_ProposesTheNote(t *testing.T) {
	id := vlog.LogID{TenantID: "acme", Database: testLogRef.Database, Log: testLogRef.Log}
	g := newFenceGroup(t)
	svc, cmds := newParentGroupLogService(t, g, noDatabases(t), newHSMProvider())
	w := newCosignerPair(t, "w1.example.com")
	note := w.cosign(t, g, id, signedLog(t, acmeCtx(), svc, testLogRef, 1, w))
	if _, err := svc.AddCosignatures(acmeCtx(), &AddCosignaturesRequest{LogRef: testLogRef, Checkpoint: note}); err != nil {
		t.Fatalf("AddCosignatures: %v", err)
	}
	subtype, tenantID, body := decodeLogCommand(t, (*cmds)[len(*cmds)-1])
	gotID, got, err := protocol.DecodeVerifiableLogAddCosignatures(tenantID, body)
	if subtype != protocol.VerifiableLogSubtypeAddCosignatures || err != nil || gotID != id || !bytes.Equal(got, note) {
		t.Fatalf("proposed sub-type %d for %v with %q, %v", subtype, gotID, got, err)
	}
}
