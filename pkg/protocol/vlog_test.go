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

package protocol

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

var testLogID = vlog.LogID{TenantID: "acme", Database: "ledger", Log: "events"}

// splitVerifiableLog checks the op byte and sub-type of cmd and returns the
// decoded tenant id and body.
func splitVerifiableLog(t *testing.T, cmd []byte, wantSubtype byte) (string, []byte) {
	t.Helper()
	if cmd[0] != OpVerifiableLog {
		t.Fatalf("op = %d, want OpVerifiableLog (%d)", cmd[0], OpVerifiableLog)
	}
	subtype, tenantID, body, err := DecodeVerifiableLogCommand(cmd[1:])
	if err != nil {
		t.Fatalf("DecodeVerifiableLogCommand: %v", err)
	}
	if subtype != wantSubtype {
		t.Fatalf("subtype = %d, want %d", subtype, wantSubtype)
	}
	return tenantID, body
}

func TestEncodeVerifiableLogCreate_RoundTrips(t *testing.T) {
	desc := vlog.Descriptor{Origin: "db.example.com/ledger", Hash: vlog.HashSHA256, VerifierKeys: []string{"k1", "k2"}, AllowExpireBodies: true}
	cmd, err := EncodeVerifiableLogCreate(testLogID, desc)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogCreate: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeCreate)
	id, got, key, err := DecodeVerifiableLogCreate(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogCreate: %v", err)
	}
	if key != nil {
		t.Fatalf("key = %+v, want none", key)
	}
	if id != testLogID {
		t.Fatalf("id = %v, want %v", id, testLogID)
	}
	if !reflect.DeepEqual(got, desc) {
		t.Fatalf("descriptor = %+v, want %+v", got, desc)
	}
}

func TestEncodeVerifiableLogCreate_FramesTheKeyRecordExplicitly(t *testing.T) {
	desc := vlog.Descriptor{Origin: "o", Hash: vlog.HashSHA256}
	value, err := json.Marshal(desc)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	name := logNameBody(testLogID.Database, testLogID.Log)
	for _, tc := range []struct {
		name string
		key  *vlog.SigningKey
		want []byte
	}{
		{"absent", nil, []byte{keyRecordAbsent}},
		{"present", &vlog.SigningKey{Version: 1, PKCS8: []byte("pk")}, []byte{keyRecordPresent, 0, 0, 0, 1, 'p', 'k'}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd, err := encodeVerifiableLogCreate(testLogID, desc, tc.key)
			if err != nil {
				t.Fatalf("encodeVerifiableLogCreate: %v", err)
			}
			_, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeCreate)
			want := binary.BigEndian.AppendUint32(append([]byte(nil), name...), uint32(len(value)))
			want = append(append(want, value...), tc.want...)
			if !bytes.Equal(body, want) {
				t.Fatalf("body = %x, want %x", body, want)
			}
		})
	}
}

func TestEncodeVerifiableLogCreateWithKey_RoundTrips(t *testing.T) {
	key, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, vlog.FirstKeyVersion)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	desc := vlog.Descriptor{Origin: "db.example.com/ledger", Hash: vlog.HashSHA256, Keys: []vlog.HeadKey{headKeyOf(t, key)}}
	cmd, err := EncodeVerifiableLogCreateWithKey(testLogID, desc, key)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogCreateWithKey: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeCreate)
	id, got, gotKey, err := DecodeVerifiableLogCreate(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogCreate: %v", err)
	}
	if id != testLogID || !reflect.DeepEqual(got, desc) {
		t.Fatalf("decoded %v %+v, want %v %+v", id, got, testLogID, desc)
	}
	if gotKey == nil || !reflect.DeepEqual(*gotKey, key) {
		t.Fatalf("key = %+v, want %+v", gotKey, key)
	}
}

// headKeyOf returns the descriptor's record of the software key k.
func headKeyOf(t *testing.T, k vlog.SigningKey) vlog.HeadKey {
	t.Helper()
	signer, _, err := k.Signer()
	if err != nil {
		t.Fatalf("Signer: %v", err)
	}
	hk, err := vlog.NewHeadKey(k.Version, vlog.KeyRef(k.Version), signer.Public())
	if err != nil {
		t.Fatalf("NewHeadKey: %v", err)
	}
	return hk
}

func TestEncodeVerifiableLogRotateKey_RoundTripsTheSoftwareRecord(t *testing.T) {
	key, err := vlog.GenerateSigningKey(vlog.SignatureECDSAP256SHA256, 2)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	next := headKeyOf(t, key)
	cmd, err := EncodeVerifiableLogRotateKey(testLogID, next, &key)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogRotateKey: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeRotateKey)
	id, got, gotKey, err := DecodeVerifiableLogRotateKey(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogRotateKey: %v", err)
	}
	if id != testLogID || !reflect.DeepEqual(got, next) {
		t.Fatalf("decoded %v %+v, want %v %+v", id, got, testLogID, next)
	}
	if gotKey == nil || !reflect.DeepEqual(*gotKey, key) {
		t.Fatalf("key = %+v, want %+v", gotKey, key)
	}
}

// A provider that keeps its key outside go-qrdb rotates with no record.
func TestEncodeVerifiableLogRotateKey_RoundTripsWithoutARecord(t *testing.T) {
	key, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, 2)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	next := headKeyOf(t, key)
	next.Ref = "hsm:slot-7"
	cmd, err := EncodeVerifiableLogRotateKey(testLogID, next, nil)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogRotateKey: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeRotateKey)
	id, got, gotKey, err := DecodeVerifiableLogRotateKey(tenantID, body)
	if err != nil || id != testLogID || !reflect.DeepEqual(got, next) || gotKey != nil {
		t.Fatalf("DecodeVerifiableLogRotateKey = %v %+v %+v, %v; want %v %+v and no record", id, got, gotKey, err, testLogID, next)
	}
}

func TestEncodeVerifiableLogRotateKey_RefusesEmptyRecord(t *testing.T) {
	for name, key := range map[string]vlog.SigningKey{
		"version 0": {PKCS8: []byte{1}},
		"no bytes":  {Version: 2},
	} {
		t.Run(name, func(t *testing.T) {
			var ice *InvalidCommandError
			if _, err := EncodeVerifiableLogRotateKey(testLogID, vlog.HeadKey{Version: 2, Ref: "2"}, &key); !errors.As(err, &ice) {
				t.Fatalf("err = %v, want *InvalidCommandError", err)
			}
		})
	}
}

func TestEncodeVerifiableLogCreateWithKey_RefusesEmptyKey(t *testing.T) {
	desc := vlog.Descriptor{Origin: "db.example.com/ledger", Hash: vlog.HashSHA256}
	for name, key := range map[string]vlog.SigningKey{
		"version 0": {PKCS8: []byte{1}},
		"no bytes":  {Version: 1},
	} {
		t.Run(name, func(t *testing.T) {
			var ice *InvalidCommandError
			if _, err := EncodeVerifiableLogCreateWithKey(testLogID, desc, key); !errors.As(err, &ice) {
				t.Fatalf("err = %v, want *InvalidCommandError", err)
			}
		})
	}
}

func TestEncodeVerifiableLogAppend_RoundTrips(t *testing.T) {
	for _, entries := range [][][]byte{
		{[]byte("one")},
		{[]byte("one"), {}, []byte("three")},
	} {
		cmd, err := EncodeVerifiableLogAppend(testLogID, entries)
		if err != nil {
			t.Fatalf("EncodeVerifiableLogAppend: %v", err)
		}
		if len(cmd) != cap(cmd) {
			t.Fatalf("len = %d, cap = %d: size precomputed wrongly", len(cmd), cap(cmd))
		}
		tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeAppend)
		id, got, err := DecodeVerifiableLogAppend(tenantID, body)
		if err != nil {
			t.Fatalf("DecodeVerifiableLogAppend: %v", err)
		}
		if id != testLogID {
			t.Fatalf("id = %v, want %v", id, testLogID)
		}
		if len(got) != len(entries) {
			t.Fatalf("entries = %d, want %d", len(got), len(entries))
		}
		for i := range entries {
			if !bytes.Equal(got[i], entries[i]) {
				t.Fatalf("entry %d = %q, want %q", i, got[i], entries[i])
			}
		}
	}
}

func TestEncodeVerifiableLogCheckpoint_RoundTrips(t *testing.T) {
	root := bytes.Repeat([]byte{0xAB}, 32)
	signed := []byte("db.example.com/ledger\n7\nq83vEjRWeJA=\n\n— key sig\n")
	cmd, err := EncodeVerifiableLogCheckpoint(testLogID, 7, root, signed)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogCheckpoint: %v", err)
	}
	if len(cmd) != cap(cmd) {
		t.Fatalf("len = %d, cap = %d: size precomputed wrongly", len(cmd), cap(cmd))
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeCheckpoint)
	id, size, gotRoot, gotSigned, err := DecodeVerifiableLogCheckpoint(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogCheckpoint: %v", err)
	}
	if id != testLogID || size != 7 || !bytes.Equal(gotRoot, root) || !bytes.Equal(gotSigned, signed) {
		t.Fatalf("got (%v, %d, %x, %q)", id, size, gotRoot, gotSigned)
	}
}

func TestEncodeVerifiableLogAddCosignatures_RoundTrips(t *testing.T) {
	note := []byte("db.example.com/ledger\n7\nq83vEjRWeJA=\n\n— w sig\n")
	cmd, err := EncodeVerifiableLogAddCosignatures(testLogID, note)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogAddCosignatures: %v", err)
	}
	if len(cmd) != cap(cmd) {
		t.Fatalf("len = %d, cap = %d: size precomputed wrongly", len(cmd), cap(cmd))
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeAddCosignatures)
	id, got, err := DecodeVerifiableLogAddCosignatures(tenantID, body)
	if err != nil || id != testLogID || !bytes.Equal(got, note) {
		t.Fatalf("got (%v, %q), %v", id, got, err)
	}

	var ice *InvalidCommandError
	if _, err := EncodeVerifiableLogAddCosignatures(testLogID, nil); !errors.As(err, &ice) {
		t.Fatalf("encode of an empty note = %v, want *InvalidCommandError", err)
	}
	if _, _, err := DecodeVerifiableLogAddCosignatures(tenantID, body[:len(body)-len(note)]); !errors.As(err, &ice) {
		t.Fatalf("decode of an empty note = %v, want *InvalidCommandError", err)
	}
	if _, _, err := DecodeVerifiableLogAddCosignatures(tenantID, body[:1]); !errors.As(err, &ice) {
		t.Fatalf("decode of a truncated name = %v, want *InvalidCommandError", err)
	}
}

func TestEncodeVerifiableLogExpireBodies_RoundTrips(t *testing.T) {
	cmd, err := EncodeVerifiableLogExpireBodies(testLogID, 1<<40)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogExpireBodies: %v", err)
	}
	if len(cmd) != cap(cmd) {
		t.Fatalf("len = %d, cap = %d: size precomputed wrongly", len(cmd), cap(cmd))
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeExpireBodies)
	id, cutoff, err := DecodeVerifiableLogExpireBodies(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogExpireBodies: %v", err)
	}
	if id != testLogID || cutoff != 1<<40 {
		t.Fatalf("got (%v, %d)", id, cutoff)
	}
}

func TestEncodeVerifiableLogDropDatabase_RoundTrips(t *testing.T) {
	for _, incarnation := range []string{"inc-1", ""} {
		cmd, err := EncodeVerifiableLogDropDatabase(testLogID.TenantID, testLogID.Database, incarnation)
		if err != nil {
			t.Fatalf("EncodeVerifiableLogDropDatabase: %v", err)
		}
		if len(cmd) != cap(cmd) {
			t.Fatalf("len = %d, cap = %d: size precomputed wrongly", len(cmd), cap(cmd))
		}
		tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeDropDatabase)
		database, gotIncarnation, err := DecodeVerifiableLogDropDatabase(tenantID, body)
		if err != nil {
			t.Fatalf("DecodeVerifiableLogDropDatabase: %v", err)
		}
		if tenantID != testLogID.TenantID || database != testLogID.Database || gotIncarnation != incarnation {
			t.Fatalf("got (%q, %q, %q)", tenantID, database, gotIncarnation)
		}
		if _, _, err := DecodeVerifiableLogDropDatabase(tenantID, body[:len(body)-1]); incarnation != "" && err == nil {
			t.Fatal("DecodeVerifiableLogDropDatabase accepted a truncated incarnation")
		}
	}
	if _, err := EncodeVerifiableLogDropDatabase(testLogID.TenantID, "", "inc-1"); err == nil {
		t.Fatal("EncodeVerifiableLogDropDatabase with no database encoded")
	}
	logCmd, err := EncodeVerifiableLogExpireBodies(testLogID, 1)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogExpireBodies: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, logCmd, VerifiableLogSubtypeExpireBodies)
	if _, _, err := DecodeVerifiableLogDropDatabase(tenantID, body); err == nil {
		t.Fatal("DecodeVerifiableLogDropDatabase accepted a command naming a log")
	}
}

func TestEncodeVerifiableLog_EmptyTenantIDRoundTrips(t *testing.T) {
	id := vlog.LogID{Database: "system", Log: "audit"}
	cmd, err := EncodeVerifiableLogExpireBodies(id, 3)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogExpireBodies: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeExpireBodies)
	got, _, err := DecodeVerifiableLogExpireBodies(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogExpireBodies: %v", err)
	}
	if got != id {
		t.Fatalf("id = %v, want %v", got, id)
	}
}

func TestEncodeVerifiableLog_RejectsInvalidLogID(t *testing.T) {
	for _, id := range []vlog.LogID{
		{TenantID: "a/b", Database: "d", Log: "l"},
		{TenantID: "t", Database: "", Log: "l"},
		{TenantID: "t", Database: "d", Log: "x/y"},
	} {
		_, err := EncodeVerifiableLogExpireBodies(id, 1)
		var ine *vlog.InvalidLogNameError
		if !errors.As(err, &ine) {
			t.Fatalf("%v: err = %v, want *vlog.InvalidLogNameError", id, err)
		}
	}
}

func TestEncodeVerifiableLog_RejectsOversizedNames(t *testing.T) {
	long := strings.Repeat("x", MaxUint16Field+1)
	for _, id := range []vlog.LogID{
		{TenantID: long, Database: "d", Log: "l"},
		{TenantID: "t", Database: long, Log: "l"},
		{TenantID: "t", Database: "d", Log: long},
	} {
		_, err := EncodeVerifiableLogExpireBodies(id, 1)
		var ftl *FieldTooLongError
		if !errors.As(err, &ftl) {
			t.Fatalf("err = %v, want *FieldTooLongError", err)
		}
	}
}

func TestEncodeVerifiableLogAppend_RejectsBatchOutOfBounds(t *testing.T) {
	for _, n := range []int{0, vlog.MaxAppendPerCommand + 1} {
		_, err := EncodeVerifiableLogAppend(testLogID, make([][]byte, n))
		var abe *vlog.AppendBatchError
		if !errors.As(err, &abe) || abe.Count != n {
			t.Fatalf("n = %d: err = %v, want *vlog.AppendBatchError", n, err)
		}
	}
}

func TestEncodeVerifiableLogCheckpoint_RejectsOversizedRoot(t *testing.T) {
	_, err := EncodeVerifiableLogCheckpoint(testLogID, 1, make([]byte, MaxUint16Field+1), nil)
	var ftl *FieldTooLongError
	if !errors.As(err, &ftl) {
		t.Fatalf("err = %v, want *FieldTooLongError", err)
	}
}

func TestDecodeVerifiableLogCommand_RejectsShortPayloads(t *testing.T) {
	for _, payload := range [][]byte{
		nil,
		{VerifiableLogSubtypeAppend},
		{VerifiableLogSubtypeAppend, 0},
		{VerifiableLogSubtypeAppend, 0, 5, 'a', 'b'},
	} {
		_, _, _, err := DecodeVerifiableLogCommand(payload)
		var ice *InvalidCommandError
		if !errors.As(err, &ice) {
			t.Fatalf("payload %v: err = %v, want *InvalidCommandError", payload, err)
		}
	}
}

// logNameBody is the database and log name prefix every body opens with.
func logNameBody(database, log string) []byte {
	b := binary.BigEndian.AppendUint16(nil, uint16(len(database)))
	b = append(b, database...)
	b = binary.BigEndian.AppendUint16(b, uint16(len(log)))
	return append(b, log...)
}

func TestDecodeVerifiableLog_RejectsMalformedBodies(t *testing.T) {
	name := logNameBody("d", "l")
	withName := func(fields ...byte) []byte { return append(append([]byte(nil), name...), fields...) }
	u32 := func(v uint32) []byte { return binary.BigEndian.AppendUint32(nil, v) }

	cases := []struct {
		name   string
		decode func([]byte) error
		body   []byte
	}{
		{"name: empty", decodeCreate, nil},
		{"name: database truncated", decodeCreate, []byte{0, 4, 'd'}},
		{"name: log length missing", decodeCreate, []byte{0, 1, 'd', 0}},
		{"name: log truncated", decodeCreate, []byte{0, 1, 'd', 0, 3, 'l'}},
		{"create: descriptor not JSON", decodeCreate, withName(append(u32(1), '{')...)},
		{"create: descriptor length missing", decodeCreate, withName(0, 0)},
		{"create: descriptor truncated", decodeCreate, withName(append(u32(3), '{', '}')...)},
		{"create: signing key truncated", decodeCreate, withName(append(u32(2), '{', '}', 1, 0, 0, 0, 1)...)},
		{"create: key record missing", decodeCreate, withName(append(u32(2), '{', '}')...)},
		{"create: trailing bytes after an absent key", decodeCreate, withName(append(u32(2), '{', '}', 0, 'x')...)},
		{"create: unknown key record presence", decodeCreate, withName(append(u32(2), '{', '}', 2, 0, 0, 0, 1, 'k')...)},
		{"create: the descriptor without its length", decodeCreate, withName([]byte(`{"origin":"o","hash":"sha256"}`)...)},
		{"rotate: key not JSON", decodeRotateKey, withName(append(u32(1), '[')...)},
		{"rotate: key length missing", decodeRotateKey, withName(0, 0)},
		{"rotate: key truncated", decodeRotateKey, withName(append(u32(3), '{', '}')...)},
		{"rotate: signing key truncated", decodeRotateKey, withName(append(u32(2), '{', '}', 1, 0, 0, 0, 2)...)},
		{"rotate: key record missing", decodeRotateKey, withName(append(u32(2), '{', '}')...)},
		{"rotate: unknown key record presence", decodeRotateKey, withName(append(u32(2), '{', '}', 7, 0, 0, 0, 2, 'k')...)},
		{"append: count missing", decodeAppend, withName(0, 0)},
		{"append: count beyond body", decodeAppend, withName(append(u32(1<<31), 0, 0, 0, 0)...)},
		{"append: entry length missing", decodeAppend, withName(append(u32(2), append(u32(4), 'a', 'b', 'c', 'd')...)...)},
		{"append: entry truncated", decodeAppend, withName(append(u32(1), append(u32(9), 'x')...)...)},
		{"append: trailing bytes", decodeAppend, withName(append(u32(1), append(u32(1), 'x', 'y')...)...)},
		{"checkpoint: size truncated", decodeCheckpoint, withName(0, 0, 0, 0, 0, 0, 0, 1, 0)},
		{"checkpoint: root truncated", decodeCheckpoint, withName(0, 0, 0, 0, 0, 0, 0, 1, 0, 32, 1)},
		{"expire: cutoff short", decodeExpire, withName(0, 0, 0, 0, 0, 0, 1)},
		{"expire: cutoff long", decodeExpire, withName(0, 0, 0, 0, 0, 0, 0, 0, 1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var ice *InvalidCommandError
			if err := tc.decode(tc.body); !errors.As(err, &ice) {
				t.Fatalf("err = %v, want *InvalidCommandError", err)
			}
		})
	}
}

func decodeCreate(body []byte) error {
	_, _, _, err := DecodeVerifiableLogCreate("t", body)
	return err
}

func decodeRotateKey(body []byte) error {
	_, _, _, err := DecodeVerifiableLogRotateKey("t", body)
	return err
}

func decodeAppend(body []byte) error {
	_, _, err := DecodeVerifiableLogAppend("t", body)
	return err
}

func decodeCheckpoint(body []byte) error {
	_, _, _, _, err := DecodeVerifiableLogCheckpoint("t", body)
	return err
}

func decodeExpire(body []byte) error {
	_, _, err := DecodeVerifiableLogExpireBodies("t", body)
	return err
}

func TestDecodeVerifiableLogAppend_EntriesDoNotGrowIntoEachOther(t *testing.T) {
	cmd, err := EncodeVerifiableLogAppend(testLogID, [][]byte{[]byte("ab"), []byte("cd")})
	if err != nil {
		t.Fatalf("EncodeVerifiableLogAppend: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeAppend)
	_, entries, err := DecodeVerifiableLogAppend(tenantID, body)
	if err != nil {
		t.Fatalf("DecodeVerifiableLogAppend: %v", err)
	}
	_ = append(entries[0], 'Z')
	if string(entries[1]) != "cd" {
		t.Fatalf("appending to entry 0 overwrote entry 1: %q", entries[1])
	}
}

// TestVerifiableLogAuditAppend_RoundTrip pins the AuditAppend sub-type: its
// own sub-type byte, so the apply can tell it from a client's Append, over
// an Append body, and the same batch bounds.
func TestVerifiableLogAuditAppend_RoundTrip(t *testing.T) {
	id := vlog.AuditLogID("acme")
	cmd, err := EncodeVerifiableLogAuditAppend(id, [][]byte{[]byte("e0"), []byte("e1")})
	if err != nil {
		t.Fatalf("EncodeVerifiableLogAuditAppend: %v", err)
	}
	if len(cmd) != cap(cmd) {
		t.Fatalf("len = %d, cap = %d: size precomputed wrongly", len(cmd), cap(cmd))
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeAuditAppend)
	got, entries, err := DecodeVerifiableLogAuditAppend(tenantID, body)
	if err != nil || got != id || len(entries) != 2 || string(entries[1]) != "e1" {
		t.Fatalf("decoded = %v, %q, %v; want %v with both entries", got, entries, err, id)
	}
	var batch *vlog.AppendBatchError
	if _, err := EncodeVerifiableLogAuditAppend(id, nil); !errors.As(err, &batch) {
		t.Fatalf("empty audit append: err = %v, want AppendBatchError", err)
	}
}

func TestEncodeVerifiableLogAppendSealed_RoundTrips(t *testing.T) {
	leaves := []vlog.SealedLeaf{
		{Hash: vlog.LeafHash([]byte("one")), Body: []byte("sealed-one")},
		{Hash: vlog.LeafHash(nil), Body: []byte{}},
	}
	cmd, err := EncodeVerifiableLogAppendSealed(testLogID, leaves)
	if err != nil {
		t.Fatalf("EncodeVerifiableLogAppendSealed: %v", err)
	}
	if len(cmd) != cap(cmd) {
		t.Fatalf("len = %d, cap = %d: size precomputed wrongly", len(cmd), cap(cmd))
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeAppendSealed)
	id, got, err := DecodeVerifiableLogAppendSealed(tenantID, body)
	if err != nil || id != testLogID || len(got) != len(leaves) {
		t.Fatalf("decoded = %v, %d leaves, %v; want %v with %d", id, len(got), err, testLogID, len(leaves))
	}
	for i := range leaves {
		if !bytes.Equal(got[i].Hash, leaves[i].Hash) || !bytes.Equal(got[i].Body, leaves[i].Body) {
			t.Fatalf("leaf %d = %x/%q, want %x/%q", i, got[i].Hash, got[i].Body, leaves[i].Hash, leaves[i].Body)
		}
	}
	_ = append(got[0].Hash, 'Z')
	_ = append(got[0].Body, 'Z')
	if !bytes.Equal(got[1].Hash, leaves[1].Hash) {
		t.Fatal("appending to leaf 0 overwrote leaf 1")
	}

	// Truncated at every byte of the body: each is refused, never a panic.
	for n := range len(body) {
		var ice *InvalidCommandError
		if _, _, err := DecodeVerifiableLogAppendSealed(tenantID, body[:n]); err == nil {
			t.Fatalf("truncated to %d: decoded, want an error", n)
		} else if n > len(body)-8 && !errors.As(err, &ice) {
			t.Fatalf("truncated to %d: err = %v, want *InvalidCommandError", n, err)
		}
	}
}

func TestEncodeVerifiableLogAppendSealed_Refusals(t *testing.T) {
	var lhe *vlog.LeafHashError
	if _, err := EncodeVerifiableLogAppendSealed(testLogID, []vlog.SealedLeaf{{Hash: make([]byte, 31), Body: []byte("b")}}); !errors.As(err, &lhe) {
		t.Fatalf("31-byte hash: err = %v, want *vlog.LeafHashError", err)
	}
	for _, n := range []int{0, vlog.MaxAppendPerCommand + 1} {
		leaves := make([]vlog.SealedLeaf, n)
		for i := range leaves {
			leaves[i].Hash = make([]byte, 32)
		}
		var abe *vlog.AppendBatchError
		if _, err := EncodeVerifiableLogAppendSealed(testLogID, leaves); !errors.As(err, &abe) || abe.Count != n {
			t.Fatalf("n = %d: err = %v, want *vlog.AppendBatchError", n, err)
		}
	}
	// A count the body cannot hold is refused before it sizes an allocation.
	cmd, err := EncodeVerifiableLogAppendSealed(testLogID, []vlog.SealedLeaf{{Hash: make([]byte, 32), Body: []byte("b")}})
	if err != nil {
		t.Fatalf("EncodeVerifiableLogAppendSealed: %v", err)
	}
	tenantID, body := splitVerifiableLog(t, cmd, VerifiableLogSubtypeAppendSealed)
	forged := append([]byte(nil), body...)
	at := len(forged) - (4 + 32 + 4 + 1)
	forged[at], forged[at+1], forged[at+2], forged[at+3] = 0xff, 0xff, 0xff, 0xff
	var ice *InvalidCommandError
	if _, _, err := DecodeVerifiableLogAppendSealed(tenantID, forged); !errors.As(err, &ice) {
		t.Fatalf("forged count: err = %v, want *InvalidCommandError", err)
	}
	// A 31-byte hash framed by hand leaves the body one byte short.
	short := append([]byte(nil), body[:at+4]...)
	short = append(short, make([]byte, 31)...)
	short = append(short, 0, 0, 0, 1, 'b')
	if _, _, err := DecodeVerifiableLogAppendSealed(tenantID, short); !errors.As(err, &ice) {
		t.Fatalf("31-byte hash: err = %v, want *InvalidCommandError", err)
	}
}
