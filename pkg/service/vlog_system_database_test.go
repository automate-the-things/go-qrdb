// Copyright 2026 Jeremy Hahn
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build qrdb_vlog

package service

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/database"
	"github.com/jeremyhahn/go-qrdb/pkg/database/databasetest"
	"github.com/jeremyhahn/go-qrdb/pkg/database/objstoredb"
	"github.com/jeremyhahn/go-qrdb/pkg/seal"
	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// TestLogService_BarrierTenantsSystemDatabaseLogsStayBehindItsBarrier pins
// that only system/audit goes where the audit resolver names: any other log of the
// system database (each transport's default database) is the tenant's own
// data, written to and read from its barrier store, and refused while the
// barrier is sealed. Listing the system database shows both.
func TestLogService_BarrierTenantsSystemDatabaseLogsStayBehindItsBarrier(t *testing.T) {
	f := newStandaloneBarrierFixture(t)
	lookup := &fakeIsolationLookup{tenants: map[string]*tenant.TenantInfo{
		"vault": {ID: "vault", IsolationType: tenant.IsolationBarrier},
	}}
	groups := &fakeLogGroups{host: barrierHomeGroup(t), sealed: map[string]bool{}}
	auditResolver := NewSystemShardAuditResolver(&mockHost{}, 1, lookup, groups)
	if err := NewReplicatedLogger(auditResolver).Emit(f.ctx, fixedAuditEvent("vault")); err != nil {
		t.Fatalf("Emit = %v, want the event in the tenant's home", err)
	}
	svc, err := NewLogService(LogServiceConfig{
		Resolver:      &standaloneBarrierResolver{f: f},
		AuditResolver: auditResolver,
		Databases:     noDatabases(t),
	})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	route := svc.(*logService).route
	releases := LogRef{Database: vlog.AuditDatabase, Log: "releases"}
	if _, err := svc.CreateLog(f.ctx, &CreateLogRequest{LogRef: releases, Origin: "example.test/vault/releases", SigningKeyType: vlog.SignatureEd25519}); err != nil {
		t.Fatalf("CreateLog(system/releases): %v", err)
	}
	if _, err := svc.Append(f.ctx, &AppendRequest{LogRef: releases, Entries: [][]byte{[]byte("v1")}}); err != nil {
		t.Fatalf("Append(system/releases): %v", err)
	}
	if route.barriers["vault"] == nil {
		t.Fatal("system/releases was not served by the tenant's barrier store")
	}
	listed, err := svc.ListLogs(f.ctx, &ListLogsRequest{Database: vlog.AuditDatabase})
	if err != nil {
		t.Fatalf("ListLogs(system): %v", err)
	}
	names := map[string]bool{}
	for _, id := range listed.Logs {
		names[id.Log] = true
	}
	if len(listed.Logs) != 2 || !names[vlog.AuditLog] || !names["releases"] {
		t.Fatalf("ListLogs(system) = %+v, want the audit log and releases", listed.Logs)
	}
	if err := f.reg.SealTenant("vault"); err != nil {
		t.Fatalf("SealTenant: %v", err)
	}
	groups.sealed["vault"] = true
	if _, err := svc.Head(f.ctx, &HeadRequest{LogRef: releases}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("Head(system/releases) while sealed = %v, want tenant.ErrTenantSealed", err)
	}
	if _, err := svc.Append(f.ctx, &AppendRequest{LogRef: releases, Entries: [][]byte{[]byte("v2")}}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("Append(system/releases) while sealed = %v, want tenant.ErrTenantSealed", err)
	}
	audit := LogRef{Database: vlog.AuditDatabase, Log: vlog.AuditLog}
	if head, err := svc.Head(f.ctx, &HeadRequest{LogRef: audit}); !errors.Is(err, tenant.ErrTenantSealed) {
		t.Fatalf("Head(system/audit) while sealed = %+v, %v; want tenant.ErrTenantSealed", head, err)
	}
	ctx := context.Background()
	if err := f.reg.UnsealTenant(ctx, "vault", seal.MustCredentials(ctx, []byte(barrierTenantPass))); err != nil {
		t.Fatalf("UnsealTenant: %v", err)
	}
	groups.sealed["vault"] = false
	if head, err := svc.Head(f.ctx, &HeadRequest{LogRef: audit}); err != nil || head.Head.Size != 1 {
		t.Fatalf("Head(system/audit) after unseal = %+v, %v; want the 1 audited event", head, err)
	}
	if head, err := svc.Head(f.ctx, &HeadRequest{LogRef: releases}); err != nil || head.Head.Size != 1 {
		t.Fatalf("Head(system/releases) after unseal = %+v, %v; want 1 entry", head, err)
	}
}

// TestLogService_BarrierSystemDatabaseSignsAndRotates pins that a barrier
// database whose writes need no drop fence (the default database name, or
// the system tenant) still signs and rotates the keys of its logs.
func TestLogService_BarrierSystemDatabaseSignsAndRotates(t *testing.T) {
	for _, tc := range []struct {
		name     string
		tenantID string
		ctx      context.Context
	}{
		{name: "system tenant", tenantID: "", ctx: context.Background()},
		{name: "tenant", tenantID: "acme", ctx: acmeCtx()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			g := newFenceGroup(t)
			mgr := newBarrierDatabaseManager(t, dir, database.WithKeyspaceReclaimer(markerReclaimer{mu: &g.mu, store: g.store}))
			svc, _ := newParentGroupLogService(t, g, mgr, nil)
			bg := context.Background()
			db, err := mgr.CreateWithCredentials(bg, database.DatabaseConfig{
				TenantID: tc.tenantID, Name: tenant.DefaultDatabase, Backend: database.BackendPebble,
				DataDir: filepath.Join(dir, "default"),
				Barrier: &database.DatabaseBarrierConfig{Enabled: true, Mode: database.BarrierModePassphrase},
			}, seal.MustCredentials(bg, []byte(barrierDatabasePass)))
			if err != nil {
				t.Fatalf("create the barrier %s database: %v", tenant.DefaultDatabase, err)
			}
			if !db.BarrierEnabled() || db.Incarnation() == "" {
				t.Fatalf("barrier enabled %v, incarnation %q; want a barrier database with an incarnation", db.BarrierEnabled(), db.Incarnation())
			}
			ref := LogRef{Database: tenant.DefaultDatabase, Log: "releases"}
			const origin = "example.test/system/releases"
			created, err := svc.CreateLog(tc.ctx, &CreateLogRequest{LogRef: ref, Origin: origin, SigningKeyType: vlog.SignatureEd25519})
			if err != nil {
				t.Fatalf("CreateLog: %v", err)
			}
			if _, err := svc.Append(tc.ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("system-entry-0001")}}); err != nil {
				t.Fatalf("Append: %v", err)
			}
			signed, err := svc.SignHead(tc.ctx, &SignHeadRequest{LogRef: ref})
			if err != nil {
				t.Fatalf("SignHead: %v", err)
			}
			pub, err := created.Key.Public()
			if err != nil {
				t.Fatalf("created key: %v", err)
			}
			if err := vlog.VerifyHead(pub, origin, signed.Head); err != nil {
				t.Fatalf("VerifyHead under the first key = %v", err)
			}
			rotated, err := svc.RotateKey(tc.ctx, &RotateKeyRequest{LogRef: ref, SigningKeyType: vlog.SignatureEd25519})
			if err != nil {
				t.Fatalf("RotateKey: %v", err)
			}
			if _, err := svc.Append(tc.ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("system-entry-0002")}}); err != nil {
				t.Fatalf("Append after RotateKey: %v", err)
			}
			signed, err = svc.SignHead(tc.ctx, &SignHeadRequest{LogRef: ref})
			if err != nil {
				t.Fatalf("SignHead after RotateKey: %v", err)
			}
			pub, err = rotated.Key.Public()
			if err != nil {
				t.Fatalf("rotated key: %v", err)
			}
			if err := vlog.VerifyHead(pub, origin, signed.Head); err != nil || signed.Head.Size != 2 {
				t.Fatalf("VerifyHead(size %d) under the rotated key = %v; want a verified head of size 2", signed.Head.Size, err)
			}
		})
	}
}

// unreachedLogResolver fails the test when a log request reaches a group.
type unreachedLogResolver struct{ t *testing.T }

func (r unreachedLogResolver) ResolveAuditShard(context.Context, string) (Host, uint64, error) {
	r.t.Error("a log request on a refused record reached the tenant's group")
	return nil, 0, errors.New("unreached")
}

// A record this node registered but refuses to open (here an objstore
// database another node writes) serves no verifiable log: a read and an
// append are refused with the record's open refusal before any group is
// resolved, so the placeholder's BarrierEnabled=false never routes them to
// the tenant's group as plain logs.
func TestLogService_RefusesARecordTheNodeDoesNotServe(t *testing.T) {
	ctx := tenant.WithTenantID(context.Background(), "acme")
	dataDir := t.TempDir()
	root := filepath.Join(t.TempDir(), "objects")

	first := databasetest.NewManager(nil, dataDir, database.WithBackendFactory(objstoredb.NewBackendFactory()))
	if _, err := first.Create(database.DatabaseConfig{
		TenantID: "acme",
		Name:     "blobs",
		Backend:  database.BackendObjstore,
		Objstore: &database.DatabaseObjstoreConfig{Provider: "local", Settings: map[string]string{"path": root}},
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	next := databasetest.NewManager(nil, dataDir, database.WithBackendFactory(objstoredb.NewBackendFactory()))
	t.Cleanup(func() { _ = next.Close() })
	next.SetLocalNode("node-b")
	if err := next.OpenAll(context.Background()); err != nil {
		t.Fatalf("OpenAll: %v", err)
	}

	svc, err := NewLogService(LogServiceConfig{Resolver: unreachedLogResolver{t: t}, Databases: next})
	if err != nil {
		t.Fatalf("NewLogService: %v", err)
	}
	ref := LogRef{Database: "blobs", Log: "events"}
	var refused *database.SingleWriterBackendError
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: [][]byte{[]byte("e")}}); !errors.As(err, &refused) {
		t.Fatalf("Append on a refused record = %v, want *database.SingleWriterBackendError", err)
	}
	if _, err := svc.GetEntries(ctx, &GetEntriesRequest{LogRef: ref, Limit: 1}); !errors.As(err, &refused) {
		t.Fatalf("GetEntries on a refused record = %v, want *database.SingleWriterBackendError", err)
	}
	if _, err := svc.Head(ctx, &HeadRequest{LogRef: ref}); !errors.As(err, &refused) {
		t.Fatalf("Head on a refused record = %v, want *database.SingleWriterBackendError", err)
	}
}

// TestBackendKV_RefusesABarrierDatabasesLogKeyspace proves the kv surface of
// a barrier database cannot write into the verifiable log keyspace. The
// database's logs live in its parent group (owner ruling 1234), so its
// backend holds none, and the keyspace stays reserved: get, put,
// put-if-absent, compare-and-swap, compare-and-delete, exists and delete of
// a reserved key are refused with a ReservedKeyError, list, list-all and
// scan never show one, a delete range over them is refused, and the log
// stays readable.
func TestBackendKV_RefusesABarrierDatabasesLogKeyspace(t *testing.T) {
	dir := t.TempDir()
	mgr := newBarrierDatabaseManager(t, dir)
	svc, _ := newParentGroupLogService(t, newFenceGroup(t), mgr, nil)
	ctx := acmeCtx()
	ref := LogRef{Database: "secure", Log: "events"}
	created, err := svc.CreateLog(ctx, &CreateLogRequest{LogRef: ref, Origin: "example.test/secure/events", SigningKeyType: vlog.SignatureEd25519})
	if err != nil {
		t.Fatalf("CreateLog: %v", err)
	}
	entries := [][]byte{[]byte("reserved-entry-0001"), []byte("reserved-entry-0002")}
	if _, err := svc.Append(ctx, &AppendRequest{LogRef: ref, Entries: entries}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	db, err := mgr.GetOwned("secure", "acme")
	if err != nil {
		t.Fatalf("GetOwned: %v", err)
	}
	bg := context.Background()
	raw, err := db.Backend().List(bg, "")
	if err != nil {
		t.Fatalf("backend List: %v", err)
	}
	var reserved []string
	for _, k := range raw {
		if vlog.IsTableKey([]byte(k)) {
			reserved = append(reserved, k)
		}
	}
	if len(reserved) != 0 {
		t.Fatalf("the barrier database's backend holds log records %q; want them in the parent group", reserved)
	}
	// The keyspace stays reserved: a key a log record would take is refused.
	reserved = []string{vlog.LogTablePrefix + "secure/events/h", vlog.LogTablePrefix}

	kv := NewNamedBackendKVService("secure", db.Backend())
	if err := kv.Put(bg, "app/visible", []byte("v")); err != nil {
		t.Fatalf("Put of a user key: %v", err)
	}
	refused := func(op string, err error) {
		t.Helper()
		var rk *ReservedKeyError
		if !errors.As(err, &rk) {
			t.Errorf("%s = %v; want a ReservedKeyError", op, err)
		}
	}
	for _, k := range reserved {
		_, err := kv.Get(bg, k)
		refused("Get", err)
		_, err = kv.GetStale(bg, k)
		refused("GetStale", err)
		refused("Put", kv.Put(bg, k, []byte("forged")))
		_, err = kv.PutIfAbsent(bg, k, []byte("forged"))
		refused("PutIfAbsent", err)
		_, err = kv.CompareAndSwap(bg, k, nil, []byte("forged"))
		refused("CompareAndSwap", err)
		_, err = kv.CompareAndDelete(bg, k, nil)
		refused("CompareAndDelete", err)
		refused("Delete", kv.Delete(bg, k))
	}
	listed, err := kv.List(bg, "")
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	all, err := kv.ListAll(bg, "")
	if err != nil {
		t.Fatalf("ListAll: %v", err)
	}
	scanned, err := kv.Scan(bg, "")
	if err != nil {
		t.Fatalf("Scan: %v", err)
	}
	for _, keys := range [][]string{listed, all} {
		for _, k := range keys {
			if vlog.IsTableKey([]byte(k)) {
				t.Errorf("list shows reserved key %q", k)
			}
		}
	}
	for k := range scanned {
		if vlog.IsTableKey([]byte(k)) {
			t.Errorf("scan shows reserved key %q", k)
		}
	}
	if _, ok := scanned["app/visible"]; !ok {
		t.Errorf("scan = %v; want the user key", scanned)
	}
	for _, r := range [][2][]byte{{nil, nil}, {[]byte(vlog.LogTablePrefix), nil}, {[]byte("\x00"), []byte("\x01")}} {
		refused("DeleteRange", kv.DeleteRange(bg, r[0], r[1]))
	}
	if err := kv.DeleteRange(bg, []byte("app/"), []byte("app0")); err != nil {
		t.Fatalf("DeleteRange of user keys: %v", err)
	}
	if _, err := kv.Get(bg, "app/visible"); err == nil {
		t.Fatal("the user key survived its delete range")
	}

	head, err := svc.Head(ctx, &HeadRequest{LogRef: ref})
	if err != nil || head.Head.Size != uint64(len(entries)) {
		t.Fatalf("Head = %+v, %v; want size %d", head, err, len(entries))
	}
	key, err := (&logKeyReader{route: svc.(*logService).route}).ReadSigningKey(ctx, created.ID, created.Key.Version)
	if err != nil || key == nil || len(key.PKCS8) == 0 {
		t.Fatalf("ReadSigningKey = %v, %v; want the log's key record", key, err)
	}
}

func TestRefuseReservedRange(t *testing.T) {
	cases := []struct {
		start, end string
		refused    bool
	}{
		{"a", "b", false},
		{"", "\x00", false},
		{"", "\x00qrdb.audit/", false},
		{"", "\x00qrdb.audit/x", true},
		{"\x00qrdb.vlog/", "", true},
		{"\x00qrdb.vlog0", "", false},
		{"\x00qrdb.audit0", "\x00qrdb.vlog/", false},
		{"\x00qrdb.audit0", "\x00qrdb.vlog/a", true},
	}
	for _, c := range cases {
		err := refuseReservedRange([]byte(c.start), []byte(c.end))
		if (err != nil) != c.refused {
			t.Errorf("refuseReservedRange(%q, %q) = %v; want refused %v", c.start, c.end, err, c.refused)
		}
	}
}
