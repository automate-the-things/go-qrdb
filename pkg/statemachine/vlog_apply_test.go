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

package statemachine

import (
	"bytes"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"errors"
	"slices"
	"testing"

	"github.com/transparency-dev/merkle/proof"
	"github.com/transparency-dev/merkle/rfc6962"

	"github.com/jeremyhahn/go-qrdb/pkg/protocol"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

var applyLog = vlog.LogID{TenantID: "acme", Database: "certs", Log: "issued"}

func applyDescriptor(expire bool) vlog.Descriptor {
	return vlog.Descriptor{Origin: "db.example.com/acme/certs", Hash: vlog.HashSHA256, VerifierKeys: []string{"key-1"}, AllowExpireBodies: expire}
}

// applyHeadKey returns the descriptor's record of key: its version, its
// software reference and its public key.
func applyHeadKey(t *testing.T, key vlog.SigningKey) vlog.HeadKey {
	t.Helper()
	signer, _, err := key.Signer()
	if err != nil {
		t.Fatalf("Signer: %v", err)
	}
	hk, err := vlog.NewHeadKey(key.Version, vlog.KeyRef(key.Version), signer.Public())
	if err != nil {
		t.Fatalf("NewHeadKey: %v", err)
	}
	return hk
}

// payloadOf returns a function that takes an encoder's two results and
// answers the command's payload -- what a state machine's dispatch hands its
// handler -- failing t on an encode error, so a call reads
// p(protocol.EncodeVerifiableLog...(...)).
func payloadOf(t *testing.T) func([]byte, error) []byte {
	return func(encoded []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatalf("encode: %v", err)
		}
		cmd, err := protocol.DecodeCommand(encoded)
		if err != nil || cmd.Op != protocol.OpVerifiableLog {
			t.Fatalf("DecodeCommand = %+v, %v; want an OpVerifiableLog command", cmd, err)
		}
		return cmd.Payload
	}
}

// corruptNodes deletes every tree node record of every named log in stg.
func corruptNodes(t *testing.T, stg *memory.MemoryStorage) {
	t.Helper()
	keys, err := stg.List([]byte(vlog.LogTablePrefix))
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	deleted := 0
	for _, k := range keys {
		if bytes.Contains(k, []byte("/n/")) {
			if err := stg.Delete(k); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			deleted++
		}
	}
	if deleted == 0 {
		t.Fatal("no tree node records to corrupt")
	}
}

// failingWriter refuses every write, as a storage fault would.
type failingWriter struct{}

func (failingWriter) Set(_, _ []byte) error { return errors.New("disk full") }
func (failingWriter) Delete(_ []byte) error { return errors.New("disk full") }

// TestApplyVerifiableLog_DispatchesEverySubtype applies each sub-type in turn
// and pins its result value: Create and Checkpoint answer 0, Append the
// first index it assigned, ExpireBodies the number of bodies it removed.
func TestApplyVerifiableLog_DispatchesEverySubtype(t *testing.T) {
	p := payloadOf(t)
	logs := vlog.NewChain()
	stg := memory.NewStorage()
	apply := func(payload []byte) uint64 {
		t.Helper()
		res, err := ApplyVerifiableLog(logs, stg, stg, payload)
		if err != nil {
			t.Fatalf("ApplyVerifiableLog = %v", err)
		}
		if msg, ok := protocol.DecodeAppError(res.Data); ok {
			t.Fatalf("ApplyVerifiableLog refused: %s", msg)
		}
		return res.Value
	}

	if v := apply(p(protocol.EncodeVerifiableLogCreate(applyLog, applyDescriptor(true)))); v != 0 {
		t.Fatalf("Create = %d, want 0", v)
	}
	if v := apply(p(protocol.EncodeVerifiableLogAppend(applyLog, [][]byte{[]byte("a"), []byte("b"), []byte("c")}))); v != 0 {
		t.Fatalf("first Append = %d, want first index 0", v)
	}
	if v := apply(p(protocol.EncodeVerifiableLogAppend(applyLog, [][]byte{[]byte("d")}))); v != 3 {
		t.Fatalf("second Append = %d, want first index 3", v)
	}

	head, err := vlog.ReadHead(stg, applyLog)
	if err != nil {
		t.Fatalf("ReadHead: %v", err)
	}
	if head.Size != 4 {
		t.Fatalf("head size = %d, want 4", head.Size)
	}
	if v := apply(p(protocol.EncodeVerifiableLogCheckpoint(applyLog, 4, head.Root, []byte("signed-4")))); v != 0 {
		t.Fatalf("Checkpoint = %d, want 0", v)
	}
	if v := apply(p(protocol.EncodeVerifiableLogExpireBodies(applyLog, 2))); v != 2 {
		t.Fatalf("ExpireBodies = %d, want 2", v)
	}

	head, err = vlog.ReadHead(stg, applyLog)
	if err != nil {
		t.Fatalf("ReadHead: %v", err)
	}
	if head.CheckpointSize != 4 || string(head.Checkpoint) != "signed-4" || head.BodiesFrom != 2 {
		t.Fatalf("head = %+v, want checkpoint 4 and bodies from 2", head)
	}

	// The database's drop reclaims the log: the first step deletes its
	// records, the next reports nothing left, and the name is free again.
	if v := apply(p(protocol.EncodeVerifiableLogDropDatabase(applyLog.TenantID, applyLog.Database, ""))); v == 0 {
		t.Fatal("DropDatabase deleted no records")
	}
	if v := apply(p(protocol.EncodeVerifiableLogDropDatabase(applyLog.TenantID, applyLog.Database, ""))); v != 0 {
		t.Fatalf("second DropDatabase = %d, want 0", v)
	}
	if _, err := vlog.ReadHead(stg, applyLog); err == nil {
		t.Fatal("ReadHead of the dropped log succeeded")
	}
	if v := apply(p(protocol.EncodeVerifiableLogCreate(applyLog, applyDescriptor(true)))); v != 0 {
		t.Fatalf("Create after the drop = %d, want 0", v)
	}
}

// TestApplyVerifiableLog_Refusals pins that every deterministic consequence of
// the committed bytes is answered as a refusal result with the kind
// RefusalKind names -- never a Go error, which would halt apply on a command
// every replica is equally unable to apply.
func TestApplyVerifiableLog_Refusals(t *testing.T) {
	p := payloadOf(t)
	create := func(t *testing.T) (*vlog.Chain, *memory.MemoryStorage) {
		t.Helper()
		logs := vlog.NewChain()
		stg := memory.NewStorage()
		if err := logs.Create(stg, applyLog, applyDescriptor(false)); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := logs.AppendEntries(stg, applyLog, [][]byte{[]byte("a"), []byte("b")}); err != nil {
			t.Fatalf("AppendEntries: %v", err)
		}
		return logs, stg
	}
	missing := vlog.LogID{TenantID: applyLog.TenantID, Database: applyLog.Database, Log: "absent"}
	appendOne := p(protocol.EncodeVerifiableLogAppend(applyLog, [][]byte{[]byte("x")}))
	auditAppendOne := p(protocol.EncodeVerifiableLogAuditAppend(vlog.AuditLogID(applyLog.TenantID), [][]byte{[]byte("x")}))
	// The encoder refuses a tenant id with a '/', so only committed bytes
	// from elsewhere can carry one: rewrite "acme" in place.
	invalidTenant := bytes.Clone(appendOne)
	copy(invalidTenant[3:7], "ac/e")

	cases := []struct {
		name    string
		payload []byte
		want    protocol.AppErrorKind
	}{
		{"existing log", p(protocol.EncodeVerifiableLogCreate(applyLog, applyDescriptor(false))), protocol.AppErrorConflict},
		{"invalid descriptor", p(protocol.EncodeVerifiableLogCreate(missing, vlog.Descriptor{})), protocol.AppErrorInvalid},
		{"missing log", p(protocol.EncodeVerifiableLogAppend(missing, [][]byte{[]byte("x")})), protocol.AppErrorInvalid},
		{"malformed body", appendOne[:len(appendOne)-1], protocol.AppErrorInvalid},
		{"invalid tenant", invalidTenant, protocol.AppErrorInvalid},
		{"checkpoint past the head", p(protocol.EncodeVerifiableLogCheckpoint(applyLog, 9, make([]byte, 32), []byte("s"))), protocol.AppErrorInvalid},
		{"checkpoint root mismatch", p(protocol.EncodeVerifiableLogCheckpoint(applyLog, 2, make([]byte, 32), []byte("s"))), protocol.AppErrorInvalid},
		{"empty checkpoint", p(protocol.EncodeVerifiableLogCheckpoint(applyLog, 2, make([]byte, 32), nil)), protocol.AppErrorInvalid},
		{"expire not allowed", p(protocol.EncodeVerifiableLogExpireBodies(applyLog, 1)), protocol.AppErrorInvalid},
		{"generic append to the audit instance", p(protocol.EncodeVerifiableLogAppend(vlog.AuditLogID(applyLog.TenantID), [][]byte{[]byte("x")})), protocol.AppErrorInvalid},
		{"audit append to a named log", p(protocol.EncodeVerifiableLogAuditAppend(applyLog, [][]byte{[]byte("x")})), protocol.AppErrorInvalid},
		{"malformed audit append", auditAppendOne[:len(auditAppendOne)-1], protocol.AppErrorInvalid},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logs, stg := create(t)
			res, err := ApplyVerifiableLog(logs, stg, stg, tc.payload)
			if err != nil {
				t.Fatalf("ApplyVerifiableLog = %v, want a refusal result", err)
			}
			msg, kind, ok := protocol.DecodeAppErrorKind(res.Data)
			if !ok {
				t.Fatalf("result %+v is not a refusal", res)
			}
			if kind != tc.want {
				t.Fatalf("refusal kind = %d (%s), want %d", kind, msg, tc.want)
			}
		})
	}

	// Every refusal the log service answers with its typed vlog error carries
	// the log-refusal marker with its reason and the size it names, so the
	// type survives the proposal (go-qrdb#912).
	type logRefusal struct {
		reason protocol.LogRefusalReason
		size   uint64
	}
	notFound := logRefusal{reason: protocol.LogRefusalNotFound}
	marked := map[string]struct {
		payload []byte
		want    logRefusal
	}{
		"append to a missing log":     {p(protocol.EncodeVerifiableLogAppend(missing, [][]byte{[]byte("x")})), notFound},
		"checkpoint of a missing log": {p(protocol.EncodeVerifiableLogCheckpoint(missing, 1, make([]byte, 32), []byte("s"))), notFound},
		"expire on a missing log":     {p(protocol.EncodeVerifiableLogExpireBodies(missing, 1)), notFound},
		"existing log":                {p(protocol.EncodeVerifiableLogCreate(applyLog, applyDescriptor(false))), logRefusal{reason: protocol.LogRefusalExists}},
		"expire not allowed":          {p(protocol.EncodeVerifiableLogExpireBodies(applyLog, 1)), logRefusal{reason: protocol.LogRefusalExpireNotAllowed}},
	}
	for name, tc := range marked {
		t.Run("log refusal marker/"+name, func(t *testing.T) {
			logs, stg := create(t)
			res, err := ApplyVerifiableLog(logs, stg, stg, tc.payload)
			if err != nil {
				t.Fatalf("ApplyVerifiableLog = %v, want a refusal result", err)
			}
			if reason, size, _, ok := protocol.DecodeLogRefusal(res.Data); !ok || (logRefusal{reason, size}) != tc.want {
				t.Fatalf("result %q = log refusal %d at size %d (%v), want %+v", res.Data, reason, size, ok, tc.want)
			}
		})
	}
	t.Run("log refusal marker/second checkpoint at a size", func(t *testing.T) {
		logs, stg := create(t)
		head, err := vlog.ReadHead(stg, applyLog)
		if err != nil {
			t.Fatalf("ReadHead: %v", err)
		}
		checkpoint := p(protocol.EncodeVerifiableLogCheckpoint(applyLog, head.Size, head.Root, []byte("signed")))
		if res, err := ApplyVerifiableLog(logs, stg, stg, checkpoint); err != nil || res.Data != nil {
			t.Fatalf("first checkpoint = %+v, %v; want it applied", res, err)
		}
		res, err := ApplyVerifiableLog(logs, stg, stg, checkpoint)
		if err != nil {
			t.Fatalf("ApplyVerifiableLog = %v, want a refusal result", err)
		}
		if reason, size, _, ok := protocol.DecodeLogRefusal(res.Data); !ok || reason != protocol.LogRefusalCheckpointExists || size != head.Size {
			t.Fatalf("second checkpoint = log refusal %d at size %d (%v), want checkpoint-exists at size %d", reason, size, ok, head.Size)
		}
	})

	t.Run("no registry", func(t *testing.T) {
		res, err := ApplyVerifiableLog(nil, memory.NewStorage(), memory.NewStorage(), appendOne)
		if err != nil {
			t.Fatalf("ApplyVerifiableLog = %v, want a refusal result", err)
		}
		if _, kind, ok := protocol.DecodeAppErrorKind(res.Data); !ok || kind != protocol.AppErrorCapability {
			t.Fatalf("result %+v, want a capability refusal", res)
		}
	})
}

// TestApplyVerifiableLog_StaleDropKeepsARecreatedDatabasesLogs pins the
// incarnation guard of the drop sub-type: a drop naming the dropped
// incarnation leaves the logs of the database created again under the name,
// which recorded its own incarnation, untouched, and a drop naming that
// incarnation reclaims them.
func TestApplyVerifiableLog_StaleDropKeepsARecreatedDatabasesLogs(t *testing.T) {
	p := payloadOf(t)
	logs, stg := vlog.NewChain(), memory.NewStorage()
	desc := applyDescriptor(false)
	desc.Incarnation = "inc-new"
	if v := mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogCreate(applyLog, desc))); v != 0 {
		t.Fatalf("Create = %d, want 0", v)
	}
	mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogAppend(applyLog, [][]byte{[]byte("a")})))

	if v := mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogDropDatabase(applyLog.TenantID, applyLog.Database, "inc-old"))); v != 0 {
		t.Fatalf("stale DropDatabase deleted %d records, want 0", v)
	}
	if head, err := vlog.ReadHead(stg, applyLog); err != nil || head.Size != 1 {
		t.Fatalf("ReadHead after the stale drop = %+v, %v; want the log intact", head, err)
	}
	if v := mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogDropDatabase(applyLog.TenantID, applyLog.Database, "inc-new"))); v == 0 {
		t.Fatal("DropDatabase of the log's own incarnation deleted nothing")
	}
	if _, err := vlog.ReadHead(stg, applyLog); err == nil {
		t.Fatal("ReadHead of the dropped log succeeded")
	}
}

// mustApply applies payload and fails on a Go error or a refusal.
func mustApply(t *testing.T, logs *vlog.Chain, stg *memory.MemoryStorage, payload []byte) uint64 {
	t.Helper()
	res, err := ApplyVerifiableLog(logs, stg, stg, payload)
	if err != nil {
		t.Fatalf("ApplyVerifiableLog: %v", err)
	}
	if _, ok := protocol.DecodeAppError(res.Data); ok {
		t.Fatalf("refused: %+v", res)
	}
	return res.Value
}

// bufferedBatch is an apply batch: writes are buffered and reach the storage
// only at commit, so a reader of the storage does not see them before.
type bufferedBatch struct {
	ops []struct {
		key, value []byte
		del        bool
	}
}

func (b *bufferedBatch) Set(key, value []byte) error {
	b.ops = append(b.ops, struct {
		key, value []byte
		del        bool
	}{key: bytes.Clone(key), value: bytes.Clone(value)})
	return nil
}

func (b *bufferedBatch) Delete(key []byte) error {
	b.ops = append(b.ops, struct {
		key, value []byte
		del        bool
	}{key: bytes.Clone(key), del: true})
	return nil
}

func (b *bufferedBatch) commit(t *testing.T, stg *memory.MemoryStorage) {
	t.Helper()
	for _, op := range b.ops {
		var err error
		if op.del {
			err = stg.Delete(op.key)
		} else {
			err = stg.Set(op.key, op.value)
		}
		if err != nil {
			t.Fatalf("commit: %v", err)
		}
	}
	b.ops = nil
}

func TestApplyVerifiableLog_AppendAndDropInOneBatch(t *testing.T) {
	p := payloadOf(t)
	run := func(packed bool) (*memory.MemoryStorage, uint64) {
		logs, stg := vlog.NewChain(), memory.NewStorage()
		desc := applyDescriptor(false)
		desc.Incarnation = "inc-1"
		mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogCreate(applyLog, desc)))
		mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogAppend(applyLog, [][]byte{[]byte("a")})))

		var deleted uint64
		logs.BeginUpdate()
		b := &bufferedBatch{}
		for _, payload := range [][]byte{
			p(protocol.EncodeVerifiableLogAppend(applyLog, [][]byte{[]byte("b"), []byte("c"), []byte("d")})),
			p(protocol.EncodeVerifiableLogDropDatabase(applyLog.TenantID, applyLog.Database, "inc-1")),
		} {
			res, err := ApplyVerifiableLog(logs, stg, b, payload)
			if err != nil {
				t.Fatalf("ApplyVerifiableLog: %v", err)
			}
			if _, ok := protocol.DecodeAppError(res.Data); ok {
				t.Fatalf("refused: %+v", res)
			}
			deleted = res.Value
			if !packed {
				b.commit(t, stg)
				logs.BeginUpdate()
			}
		}
		b.commit(t, stg)
		if err := vlog.NewChain().Restore(stg); err != nil {
			t.Fatalf("Restore after the drop: %v", err)
		}
		if _, err := vlog.ReadHead(stg, applyLog); err == nil {
			t.Fatal("ReadHead of the dropped log succeeded")
		}
		return stg, deleted
	}
	packedStg, packed := run(true)
	separateStg, separate := run(false)
	if packed != separate {
		t.Fatalf("packed drop deleted %d records; separate applies %d", packed, separate)
	}
	keys := func(stg *memory.MemoryStorage) []string {
		it := stg.NewIterator(&storage.IteratorOptions{})
		var out []string
		for ok := it.SeekToFirst(); ok && it.Valid(); ok = it.Next() {
			out = append(out, string(it.Key()))
		}
		_ = it.Close()
		return out
	}
	pk, sk := keys(packedStg), keys(separateStg)
	if !slices.Equal(pk, sk) {
		t.Fatalf("packed apply leaves %q; separate applies leave %q", pk, sk)
	}
}

func TestApplyVerifiableLog_AppendSealedFoldsTheGivenLeafHash(t *testing.T) {
	p := payloadOf(t)
	logs, stg := vlog.NewChain(), memory.NewStorage()
	mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogCreate(applyLog, applyDescriptor(false))))
	mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogAppend(applyLog, [][]byte{[]byte("a")})))

	plain := [][]byte{[]byte("secret-1"), []byte("secret-2")}
	leaves := make([]vlog.SealedLeaf, len(plain))
	for i, e := range plain {
		leaves[i] = vlog.SealedLeaf{Hash: vlog.LeafHash(e), Body: append([]byte("ct:"), e...)}
	}
	if first := mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogAppendSealed(applyLog, leaves))); first != 1 {
		t.Fatalf("first index = %d, want 1", first)
	}
	head, err := vlog.ReadHead(stg, applyLog)
	if err != nil || head.Size != 3 {
		t.Fatalf("ReadHead = %+v, %v, want size 3", head, err)
	}
	for i, e := range plain {
		idx := uint64(i + 1)
		path, err := vlog.Inclusion(stg, applyLog, idx, head.Size)
		if err != nil {
			t.Fatalf("Inclusion(%d): %v", idx, err)
		}
		if err := proof.VerifyInclusion(rfc6962.DefaultHasher, idx, head.Size, vlog.LeafHash(e), path, head.Root); err != nil {
			t.Fatalf("inclusion of plaintext %d: %v", idx, err)
		}
	}
	got, err := vlog.Get(stg, applyLog, 1, 2)
	if err != nil || len(got) != 2 {
		t.Fatalf("Get = %v, %v", got, err)
	}
	for i, e := range got {
		if !bytes.Equal(e.Body, leaves[i].Body) {
			t.Fatalf("body %d = %q, want the sealed bytes %q", i, e.Body, leaves[i].Body)
		}
	}
	// A malformed body is refused like Append's, applying nothing.
	res, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogAppendSealed(applyLog, leaves))[:20])
	if err != nil {
		t.Fatalf("ApplyVerifiableLog(truncated): %v", err)
	}
	if _, ok := protocol.DecodeAppError(res.Data); !ok {
		t.Fatalf("truncated sealed append: %+v, want a refusal", res)
	}
}

// TestApplyVerifiableLog_SealedKeyRecordsAreStoredUnopened pins sub-types
// CreateSealedKey and RotateSealedKey: apply stores a key record whose PKCS8
// is sealed as it is, checking only its version, while Create and RotateKey
// still refuse a record they cannot decode.
func TestApplyVerifiableLog_SealedKeyRecordsAreStoredUnopened(t *testing.T) {
	p := payloadOf(t)
	gen := func(version uint32) vlog.SigningKey {
		t.Helper()
		k, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, version)
		if err != nil {
			t.Fatalf("GenerateSigningKey: %v", err)
		}
		return k
	}
	first, second := gen(vlog.FirstKeyVersion), gen(vlog.FirstKeyVersion+1)
	desc := applyDescriptor(false)
	desc.Keys = []vlog.HeadKey{applyHeadKey(t, first)}
	sealedFirst := vlog.SigningKey{Version: first.Version, PKCS8: []byte("sealed-record-first")}
	sealedSecond := vlog.SigningKey{Version: second.Version, PKCS8: []byte("sealed-record-second")}
	refused := func(name string, payload []byte) {
		t.Helper()
		logs, stg := vlog.NewChain(), memory.NewStorage()
		res, err := ApplyVerifiableLog(logs, stg, stg, payload)
		if err != nil {
			t.Fatalf("%s: ApplyVerifiableLog = %v, want a refusal result", name, err)
		}
		if _, ok := protocol.DecodeAppError(res.Data); !ok {
			t.Fatalf("%s: %+v, want a refusal", name, res)
		}
	}
	refused("Create with a sealed record", p(protocol.EncodeVerifiableLogCreateWithKey(applyLog, desc, sealedFirst)))
	refused("CreateSealedKey at another version", p(protocol.EncodeVerifiableLogCreateSealedKey(applyLog, desc, sealedSecond)))

	logs, stg := vlog.NewChain(), memory.NewStorage()
	mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogCreateSealedKey(applyLog, desc, sealedFirst)))
	if got, err := vlog.ReadSigningKey(stg, applyLog, first.Version); err != nil || !bytes.Equal(got.PKCS8, sealedFirst.PKCS8) {
		t.Fatalf("key record 1 = %v, %v; want the sealed bytes", got, err)
	}
	next := applyHeadKey(t, second)
	if v := mustApply(t, logs, stg, p(protocol.EncodeVerifiableLogRotateSealedKey(applyLog, next, sealedSecond))); v != uint64(second.Version) {
		t.Fatalf("RotateSealedKey value = %d, want %d", v, second.Version)
	}
	if got, err := vlog.ReadSigningKey(stg, applyLog, second.Version); err != nil || !bytes.Equal(got.PKCS8, sealedSecond.PKCS8) {
		t.Fatalf("key record 2 = %v, %v; want the sealed bytes", got, err)
	}
	res, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogRotateKey(applyLog, applyHeadKey(t, gen(3)), &vlog.SigningKey{Version: 3, PKCS8: []byte("sealed-record-third")})))
	if err != nil {
		t.Fatalf("RotateKey with a sealed record: %v", err)
	}
	if _, ok := protocol.DecodeAppError(res.Data); !ok {
		t.Fatalf("RotateKey with a sealed record: %+v, want a refusal", res)
	}
}

// TestApplyVerifiableLog_CreateWithKey covers a Create carrying the log's
// head-signing key: the key lands in the same apply as the descriptor, and a
// key of a type RFC 9162 does not allow is refused with nothing written.
func TestApplyVerifiableLog_CreateWithKey(t *testing.T) {
	p := payloadOf(t)
	key, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, vlog.FirstKeyVersion)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	desc := applyDescriptor(false)
	desc.Keys = []vlog.HeadKey{applyHeadKey(t, key)}

	t.Run("applied", func(t *testing.T) {
		logs, stg := vlog.NewChain(), memory.NewStorage()
		res, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogCreateWithKey(applyLog, desc, key)))
		if err != nil {
			t.Fatalf("ApplyVerifiableLog: %v", err)
		}
		if _, ok := protocol.DecodeAppError(res.Data); ok {
			t.Fatalf("create refused: %+v", res)
		}
		got, err := vlog.ReadSigningKey(stg, applyLog, key.Version)
		if err != nil || !bytes.Equal(got.PKCS8, key.PKCS8) {
			t.Fatalf("ReadSigningKey = %+v, %v", got, err)
		}
	})

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	rsaDER, err := x509.MarshalPKCS8PrivateKey(rsaKey)
	if err != nil {
		t.Fatalf("MarshalPKCS8PrivateKey: %v", err)
	}
	t.Run("rsa refused", func(t *testing.T) {
		logs, stg := vlog.NewChain(), memory.NewStorage()
		res, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogCreateWithKey(applyLog, desc, vlog.SigningKey{Version: 1, PKCS8: rsaDER})))
		if err != nil {
			t.Fatalf("ApplyVerifiableLog = %v, want a refusal result", err)
		}
		if _, kind, ok := protocol.DecodeAppErrorKind(res.Data); !ok || kind != protocol.AppErrorInvalid {
			t.Fatalf("result %+v, want an invalid refusal", res)
		}
		if keys, err := stg.List([]byte(vlog.LogTablePrefix)); err != nil || len(keys) != 0 {
			t.Fatalf("a refused create left %d records (%v)", len(keys), err)
		}
	})
}

// TestApplyVerifiableLog_RotateKey covers a RotateKey: the next key is
// appended to the descriptor, the software record lands in the same apply,
// a key held outside go-qrdb lands with no record, and a version other than
// the next one is refused as a conflict with nothing written.
func TestApplyVerifiableLog_RotateKey(t *testing.T) {
	p := payloadOf(t)
	first, err := vlog.GenerateSigningKey(vlog.SignatureEd25519, vlog.FirstKeyVersion)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	second, err := vlog.GenerateSigningKey(vlog.SignatureECDSAP256SHA256, vlog.FirstKeyVersion+1)
	if err != nil {
		t.Fatalf("GenerateSigningKey: %v", err)
	}
	created := func(t *testing.T) (*vlog.Chain, *memory.MemoryStorage) {
		t.Helper()
		desc := applyDescriptor(false)
		desc.Keys = []vlog.HeadKey{applyHeadKey(t, first)}
		logs, stg := vlog.NewChain(), memory.NewStorage()
		res, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogCreateWithKey(applyLog, desc, first)))
		if err != nil {
			t.Fatalf("ApplyVerifiableLog: %v", err)
		}
		if _, ok := protocol.DecodeAppError(res.Data); ok {
			t.Fatalf("create refused: %+v", res)
		}
		return logs, stg
	}
	next := applyHeadKey(t, second)

	t.Run("software record", func(t *testing.T) {
		logs, stg := created(t)
		res, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogRotateKey(applyLog, next, &second)))
		if err != nil {
			t.Fatalf("ApplyVerifiableLog: %v", err)
		}
		if _, ok := protocol.DecodeAppError(res.Data); ok || res.Value != uint64(second.Version) {
			t.Fatalf("result = %+v, want the new version %d", res, second.Version)
		}
		desc, err := vlog.ReadDescriptor(stg, applyLog)
		if err != nil {
			t.Fatalf("Descriptor: %v", err)
		}
		if cur, ok := desc.CurrentKey(); !ok || cur.Version != second.Version || len(desc.Keys) != 2 {
			t.Fatalf("descriptor keys = %+v, want two with version %d current", desc.Keys, second.Version)
		}
		got, err := vlog.ReadSigningKey(stg, applyLog, second.Version)
		if err != nil || !bytes.Equal(got.PKCS8, second.PKCS8) {
			t.Fatalf("ReadSigningKey = %+v, %v", got, err)
		}
	})

	t.Run("external key", func(t *testing.T) {
		logs, stg := created(t)
		external := next
		external.Ref = "hsm:slot-2"
		res, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogRotateKey(applyLog, external, nil)))
		if err != nil {
			t.Fatalf("ApplyVerifiableLog: %v", err)
		}
		if _, ok := protocol.DecodeAppError(res.Data); ok {
			t.Fatalf("rotate refused: %+v", res)
		}
		var notFound *vlog.KeyNotFoundError
		if _, err := vlog.ReadSigningKey(stg, applyLog, second.Version); !errors.As(err, &notFound) {
			t.Fatalf("ReadSigningKey = %v, want KeyNotFoundError: an external key writes no record", err)
		}
	})

	t.Run("version conflict", func(t *testing.T) {
		logs, stg := created(t)
		stale := applyHeadKey(t, first)
		res, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogRotateKey(applyLog, stale, nil)))
		if err != nil {
			t.Fatalf("ApplyVerifiableLog = %v, want a refusal result", err)
		}
		if _, kind, ok := protocol.DecodeAppErrorKind(res.Data); !ok || kind != protocol.AppErrorConflict {
			t.Fatalf("result %+v, want a conflict refusal", res)
		}
		desc, err := vlog.ReadDescriptor(stg, applyLog)
		if err != nil || len(desc.Keys) != 1 {
			t.Fatalf("descriptor keys = %+v (%v), want the one key left alone", desc.Keys, err)
		}
	})

	t.Run("malformed body", func(t *testing.T) {
		logs, stg := created(t)
		payload := p(protocol.EncodeVerifiableLogRotateKey(applyLog, next, nil))
		res, err := ApplyVerifiableLog(logs, stg, stg, payload[:len(payload)-1])
		if err != nil {
			t.Fatalf("ApplyVerifiableLog = %v, want a refusal result", err)
		}
		if _, kind, ok := protocol.DecodeAppErrorKind(res.Data); !ok || kind != protocol.AppErrorInvalid {
			t.Fatalf("result %+v, want an invalid refusal", res)
		}
	})
}

// TestApplyVerifiableLog_Halts pins the other side of the rule: a framing this
// binary does not recognise, and a fault in this replica's own storage, are
// returned as Go errors so apply halts rather than answering a refusal its
// peers did not make.
func TestApplyVerifiableLog_Halts(t *testing.T) {
	p := payloadOf(t)
	appendOne := p(protocol.EncodeVerifiableLogAppend(applyLog, [][]byte{[]byte("x")}))
	unknown := append([]byte{0xFF}, appendOne[1:]...)

	for name, payload := range map[string][]byte{
		"truncated framing": {protocol.VerifiableLogSubtypeAppend, 0},
		"unknown sub-type":  unknown,
	} {
		t.Run(name, func(t *testing.T) {
			var ice *protocol.InvalidCommandError
			if _, err := ApplyVerifiableLog(vlog.NewChain(), memory.NewStorage(), memory.NewStorage(), payload); !errors.As(err, &ice) {
				t.Fatalf("ApplyVerifiableLog = %v, want *protocol.InvalidCommandError", err)
			}
		})
	}

	t.Run("table write fault", func(t *testing.T) {
		stg := memory.NewStorage()
		var twe *vlog.TableWriteError
		_, err := ApplyVerifiableLog(vlog.NewChain(), stg, failingWriter{}, p(protocol.EncodeVerifiableLogCreate(applyLog, applyDescriptor(false))))
		if !errors.As(err, &twe) {
			t.Fatalf("ApplyVerifiableLog = %v, want *vlog.TableWriteError", err)
		}
	})

	t.Run("corrupt table", func(t *testing.T) {
		logs := vlog.NewChain()
		stg := memory.NewStorage()
		if err := logs.Create(stg, applyLog, applyDescriptor(false)); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := logs.AppendEntries(stg, applyLog, [][]byte{[]byte("a"), []byte("b"), []byte("c")}); err != nil {
			t.Fatalf("AppendEntries: %v", err)
		}
		// Remove every tree node so the checkpoint's root at size 1 cannot
		// be recomputed: a fault in this replica's table, not in the bytes.
		corruptNodes(t, stg)
		logs.BeginUpdate()
		var cte *vlog.CorruptTableError
		_, err := ApplyVerifiableLog(logs, stg, stg, p(protocol.EncodeVerifiableLogCheckpoint(applyLog, 1, make([]byte, 32), []byte("s"))))
		if !errors.As(err, &cte) {
			t.Fatalf("ApplyVerifiableLog = %v, want *vlog.CorruptTableError", err)
		}
	})
}
