package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/audit"
)

func TestStandaloneBackupErrors_NameTheirSubject(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want []string
	}{
		{&BackupDedicatedStoreError{Unit: "tenant/acme", Database: "vault"}, []string{"tenant/acme", `"vault"`, "dedicated"}},
		{&BackupRunModeMismatchError{BackupID: "b1", BackupMode: BackupRunModeRaft, NodeMode: BackupRunModeStandalone}, []string{"b1", "raft", "standalone"}},
		{&RestoreTargetNotEmptyError{Unit: "system"}, []string{"system", "not empty"}},
		{&BackupAddressingModeError{Field: "shard_ids", Mode: BackupRunModeStandalone}, []string{"shard_ids", "standalone"}},
		{&BackupUnitNotFoundError{Unit: "tenant/gone"}, []string{"tenant/gone", "not found"}},
	} {
		msg := tc.err.Error()
		for _, w := range tc.want {
			if !strings.Contains(msg, w) {
				t.Errorf("%T.Error() = %q; want it to name %q", tc.err, msg, w)
			}
		}
	}
}

func TestBackupService_PlaintextRestoreGateAndSettleAreAudited(t *testing.T) {
	logger := &spyAuditLogger{}
	svc := mustNewBackupService(t, newMockSnapshotProvider(), WithAuditLogger(logger))
	bs := svc.(*BackupService)
	if err := bs.GatePlaintextRestore(context.Background(), "b1", "/backups/b1"); err != nil {
		t.Fatalf("GatePlaintextRestore: %v", err)
	}
	bs.SettlePlaintextRestore(context.Background(), "b1", "/backups/b1", &BackupRestoreError{BackupID: "b1", Err: errors.New("boom")})
	if logger.emitCalls != 2 {
		t.Fatalf("audit records = %d; want gate + settle", logger.emitCalls)
	}

	logger.emitErr = errors.New("disk full")
	var gateErr *audit.GateError
	if err := bs.GatePlaintextRestore(context.Background(), "b2", "/backups/b2"); !errors.As(err, &gateErr) {
		t.Fatalf("GatePlaintextRestore with an unrecordable audit = %v; want *audit.GateError", err)
	}
}

func TestPlaintextAuditReason_ClassifiesTheFailure(t *testing.T) {
	for want, err := range map[string]error{
		"create-failed":       &BackupCreateError{Err: errors.New("x")},
		"restore-failed":      &BackupRestoreError{Err: errors.New("x")},
		"verification-failed": &BackupVerificationFailedError{Err: errors.New("x")},
		"shard-not-found":     &BackupShardNotFoundError{},
		"checksum-mismatch":   &BackupChecksumMismatchError{},
		"metadata-mismatch":   &BackupMetadataMismatchError{},
		"operation-failed":    errors.New("x"),
	} {
		if got := plaintextAuditReason(err); got != want {
			t.Errorf("plaintextAuditReason(%T) = %q; want %q", err, got, want)
		}
	}
}

func TestLocalUnitProvider_WithSerialSharesTheLock(t *testing.T) {
	var mu sync.Mutex
	p := (&LocalUnitProvider{}).WithSerial(&mu)
	if p.serial != &mu {
		t.Fatal("WithSerial did not take the lock")
	}
}

func TestStandaloneSelection_ExcludesOtherUnitsAndRefusesDedicated(t *testing.T) {
	prefix := func(db string) [][]byte { return [][]byte{[]byte(db + "/")} }
	src := StandaloneUnitSource{
		Unit:           BackupUnit{Kind: BackupUnitSystem, Databases: []string{"orders"}},
		DatabasePrefix: prefix,
		Exclude:        [][]byte{[]byte("orders/tenant-x/")},
	}
	keep := leaseSelects(src)
	if !keep([]byte("orders/a")) || keep([]byte("orders/tenant-x/a")) || keep([]byte("users/a")) {
		t.Fatal("leaseSelects kept the wrong keys")
	}

	scan, sel := selection(src, false)
	if len(scan) != 1 || string(scan[0]) != "orders/" {
		t.Fatalf("scan = %q; want the database prefix", scan)
	}
	if !sel([]byte("orders/a")) || sel([]byte("orders/tenant-x/a")) || sel([]byte("users/a")) {
		t.Fatal("selection kept the wrong keys")
	}

	// Through StoreKey: a stored record of no single key is kept by the
	// exclusion, and selected only if the inner selection takes it.
	src.StoreKey = func(stored []byte) ([]byte, bool) {
		if len(stored) == 0 || stored[0] != '#' {
			return nil, false
		}
		return stored[1:], true
	}
	scan, sel = selection(src, false)
	if len(scan) != 1 || scan[0] != nil {
		t.Fatalf("scan through StoreKey = %q; want the whole store", scan)
	}
	if !sel([]byte("#orders/a")) || sel([]byte("#orders/tenant-x/a")) || sel([]byte("orders/a")) {
		t.Fatal("selection through StoreKey kept the wrong keys")
	}

	if err := refuseDedicated(src); err != nil {
		t.Fatalf("refuseDedicated with no dedicated databases = %v", err)
	}
	src.Dedicated = []string{"vault", "ledger"}
	if err := refuseDedicated(src); err != nil {
		t.Fatalf("refuseDedicated outside the selection = %v", err)
	}
	src.Unit.Databases = nil
	var ded *BackupDedicatedStoreError
	if err := refuseDedicated(src); !errors.As(err, &ded) || ded.Database != "ledger" {
		t.Fatalf("refuseDedicated over a whole unit = %v; want the first dedicated database refused", err)
	}
}

func TestUnitParts_RoundTripAndRefuseMalformedEncodings(t *testing.T) {
	enc := encodeUnitParts([]byte("store"), nil, []byte("catalog"), []byte("vectors"))
	store, shard, catalog, vectors, err := decodeUnitParts(enc)
	if err != nil || string(store) != "store" || len(shard) != 0 || string(catalog) != "catalog" || string(vectors) != "vectors" {
		t.Fatalf("decodeUnitParts = %q, %q, %q, %q, %v", store, shard, catalog, vectors, err)
	}
	for name, data := range map[string][]byte{
		"empty":            nil,
		"length past data": {0x05, 'a'},
		"missing shard":    {0x01, 'a'},
		"missing catalog":  {0x00, 0x00},
		"missing vectors":  {0x00, 0x00, 0x00},
		"trailing bytes":   append(append([]byte(nil), enc...), 0x00),
	} {
		if _, _, _, _, err := decodeUnitParts(data); err == nil {
			t.Errorf("decodeUnitParts(%s) accepted %x", name, data)
		}
	}
}

type databaseShard struct {
	StandaloneShardUnit
	StandaloneShardDatabases
}

func TestSelectsDatabases_NeedsPrefixesAndADatabaseAwareShard(t *testing.T) {
	prefix := func(db string) [][]byte { return [][]byte{[]byte(db + "/")} }
	for name, tc := range map[string]struct {
		src  StandaloneUnitSource
		want bool
	}{
		"no prefixes":          {StandaloneUnitSource{}, false},
		"store only":           {StandaloneUnitSource{DatabasePrefix: prefix}, true},
		"whole-unit shard":     {StandaloneUnitSource{DatabasePrefix: prefix, Shard: struct{ StandaloneShardUnit }{}}, false},
		"database-aware shard": {StandaloneUnitSource{DatabasePrefix: prefix, Shard: databaseShard{}}, true},
	} {
		if got := selectsDatabases(tc.src); got != tc.want {
			t.Errorf("selectsDatabases(%s) = %v; want %v", name, got, tc.want)
		}
	}
}

func TestWithTenantHost_MarksTheProvider(t *testing.T) {
	p := NewHostShardSnapshotProvider(nil, WithTenantHost())
	if hp, ok := p.(*hostShardSnapshotProvider); !ok || !hp.tenantHost {
		t.Fatalf("provider %T not marked as a tenant host", p)
	}
}

func TestStandaloneBackup_VerifyNamesATamperedOrMissingUnit(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	artifacts := sink.shards[info.ID]
	var id uint64
	for k := range artifacts {
		id = k
		break
	}
	verifyFails := func(name, want string) {
		t.Helper()
		vr, err := svc.VerifyBackup(ctx, info.ID)
		if err != nil {
			t.Fatalf("%s: VerifyBackup: %v", name, err)
		}
		found := false
		for _, e := range vr.Errors {
			found = found || strings.Contains(e, want)
		}
		if vr.Valid || !found {
			t.Fatalf("%s: VerifyBackup = %+v; want invalid naming %q", name, vr, want)
		}
	}

	stored := artifacts[id]
	artifacts[id] = append(append([]byte(nil), stored...), 0x00)
	verifyFails("tampered unit", "digest mismatch")

	delete(artifacts, id)
	verifyFails("missing unit", "not found")
	artifacts[id] = stored
}
