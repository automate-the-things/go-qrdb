package service

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/storage"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

var errCaptureFault = errors.New("injected capture fault")

// snapFailStore is a store whose snapshot cannot be opened.
type snapFailStore struct{ *memory.MemoryStorage }

func (snapFailStore) Snapshot() (storage.Snapshot, error) { return nil, errCaptureFault }

// faultShard is a shard part whose export, prefix read or pin fails as set.
type faultShard struct {
	exportErr error
	readErr   error
}

func (s faultShard) ExportSnapshot(context.Context) ([]byte, error) {
	return []byte("snap"), s.exportErr
}
func (faultShard) ImportSnapshot(context.Context, []byte) error { return nil }
func (s faultShard) ReadPrefixes(context.Context, [][]byte) ([]ShardKeyValue, error) {
	return nil, s.readErr
}
func (faultShard) WriteKeys(context.Context, []ShardKeyValue) error { return nil }

// faultPinner pins a shard part, or fails to; the pinned part's export
// fails with pinnedErr.
type faultPinner struct {
	faultShard
	pinErr    error
	pinnedErr error
}

func (p faultPinner) PinExport(context.Context, bool) (StandaloneShardPin, error) {
	if p.pinErr != nil {
		return nil, p.pinErr
	}
	return faultPin{faultShard{exportErr: p.pinnedErr}}, nil
}

type faultPin struct{ faultShard }

func (faultPin) Close() error { return nil }

// faultCatalog is a unit catalog whose record cannot be read.
type faultCatalog struct{}

func (faultCatalog) ReadRecord(context.Context) ([]byte, error)  { return nil, errCaptureFault }
func (faultCatalog) RestoreRecord(context.Context, []byte) error { return nil }

func openFence() BackupFence {
	return BackupFenceFunc(func(context.Context) (func(), error) { return func() {}, nil })
}

func tenantSource(id string, store storage.Storage) StandaloneUnitSource {
	return StandaloneUnitSource{Unit: BackupUnit{Kind: BackupUnitTenant, TenantID: id, Databases: []string{"default"}}, Store: store, DatabasePrefix: dbPrefix}
}

func fixedSources(srcs ...StandaloneUnitSource) func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
	return func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return srcs, nil }
}

func TestLocalUnitProvider_CaptureFaults(t *testing.T) {
	ctx := context.Background()
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	acmeDB := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
	for name, tc := range map[string]struct {
		fence   BackupFence
		sources func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error)
		keys    TenantUnitKeyFunc
		audit   func(t *testing.T) string
		units   []BackupUnit
		want    func(error) bool
	}{
		"sources fail": {
			sources: func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault },
			want:    func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"sources fail at the cut": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				calls := 0
				return func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
					calls++
					if calls > 1 {
						return nil, errCaptureFault
					}
					return []StandaloneUnitSource{tenantSource("acme", memory.NewStorage())}, nil
				}
			}(),
			want: func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"unknown unit": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			units:   []BackupUnit{{Kind: BackupUnitTenant, TenantID: "nobody"}},
			want: func(err error) bool {
				var nf *BackupUnitNotFoundError
				return errors.As(err, &nf)
			},
		},
		"vector namespaces": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", memory.NewStorage())
				src.Vectors = []string{"zeta", "alpha"}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want: func(err error) bool {
				var ve *BackupVectorStoreError
				return errors.As(err, &ve) && ve.Namespace == "alpha" && strings.Contains(ve.Error(), "alpha")
			},
		},
		"catalog record": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", memory.NewStorage())
				src.Catalog = faultCatalog{}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"fence": {
			fence:   BackupFenceFunc(func(context.Context) (func(), error) { return nil, errCaptureFault }),
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			units:   []BackupUnit{acme},
			want:    func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"tenant key fails": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			keys:    func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault },
			units:   []BackupUnit{acme},
			want: func(err error) bool {
				var ku *BackupTenantKeyUnavailableError
				return errors.As(err, &ku) && ku.TenantID == "acme" && errors.Is(err, errCaptureFault)
			},
		},
		"tenant key unavailable": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			keys: func(context.Context, string) (*TenantUnitKey, error) {
				return nil, &BackupTenantKeyUnavailableError{TenantID: "acme"}
			},
			units: []BackupUnit{acme},
			want: func(err error) bool {
				var ku *BackupTenantKeyUnavailableError
				return errors.As(err, &ku) && ku.Err == nil
			},
		},
		"tenant key without unwrap": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			keys: func(context.Context, string) (*TenantUnitKey, error) {
				return &TenantUnitKey{KeyID: "k", Wrap: func(b []byte) ([]byte, error) { return b, nil }}, nil
			},
			units: []BackupUnit{acme},
			want: func(err error) bool {
				var ku *BackupTenantKeyUnavailableError
				return errors.As(err, &ku)
			},
		},
		"pin": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultPinner{pinErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"pinned export": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultPinner{pinnedErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"shard export": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultShard{exportErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"whole shard database keys": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultShard{readErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acme},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"selected shard database keys": {
			sources: func() func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
				src := tenantSource("acme", nil)
				src.Shard = faultShard{readErr: errCaptureFault}
				return fixedSources(src)
			}(),
			units: []BackupUnit{acmeDB},
			want:  func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"store snapshot": {
			sources: fixedSources(tenantSource("acme", snapFailStore{memory.NewStorage()})),
			units:   []BackupUnit{acme},
			want:    func(err error) bool { return errors.Is(err, errCaptureFault) },
		},
		"audit trail stat": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			audit: func(t *testing.T) string {
				file := filepath.Join(t.TempDir(), "file")
				if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				return filepath.Join(file, "audit.trail")
			},
			units: []BackupUnit{acme},
			want:  func(err error) bool { return err != nil && !errors.Is(err, os.ErrNotExist) },
		},
		"audit trail read": {
			sources: fixedSources(tenantSource("acme", memory.NewStorage())),
			audit: func(t *testing.T) string {
				dir := filepath.Join(t.TempDir(), "trail")
				if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o700); err != nil {
					t.Fatal(err)
				}
				return dir
			},
			units: []BackupUnit{acme},
			want:  func(err error) bool { return err != nil },
		},
	} {
		t.Run(name, func(t *testing.T) {
			fence := tc.fence
			if fence == nil {
				fence = openFence()
			}
			audit := ""
			if tc.audit != nil {
				audit = tc.audit(t)
			}
			p := NewLocalUnitProvider(fence, tc.sources, audit)
			if tc.keys != nil {
				p = p.WithTenantKeys(tc.keys)
			}
			c, err := p.Capture(ctx, tc.units)
			if c != nil || !tc.want(err) {
				t.Fatalf("Capture = %v, %v", c, err)
			}
		})
	}
}

func TestLocalUnitProvider_UnitsAndDumpFaults(t *testing.T) {
	ctx := context.Background()
	p := NewLocalUnitProvider(openFence(), func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) {
		return nil, errCaptureFault
	}, "")
	if units, err := p.Units(ctx); units != nil || !errors.Is(err, errCaptureFault) {
		t.Fatalf("Units = %v, %v; want the sources fault", units, err)
	}

	// A capture whose context ends while it streams a unit stops there.
	store := memory.NewStorage()
	if err := store.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	p = NewLocalUnitProvider(openFence(), fixedSources(tenantSource("acme", store)), "")
	if c, err := p.Capture(cancelled, []BackupUnit{{Kind: BackupUnitTenant, TenantID: "acme"}}); c != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("Capture on a cancelled context = %v, %v", c, err)
	}
}

// loadShard is a shard part for loadUnit: it records what it is given and
// fails its import, emptiness check or revert as set.
type loadShard struct {
	importErr error
	empty     bool
	emptyErr  error
	revertErr error
	reverted  *bool
	written   *[]ShardKeyValue
}

func (s loadShard) ExportSnapshot(context.Context) ([]byte, error) { return nil, nil }
func (s loadShard) ImportSnapshot(context.Context, []byte) error   { return s.importErr }
func (s loadShard) ScopeEmpty(context.Context) (bool, error)       { return s.empty, s.emptyErr }
func (s loadShard) ReadPrefixes(context.Context, [][]byte) ([]ShardKeyValue, error) {
	return nil, nil
}
func (s loadShard) WriteKeys(_ context.Context, kvs []ShardKeyValue) error {
	if s.written != nil {
		*s.written = append(*s.written, kvs...)
	}
	return nil
}
func (s loadShard) RevertImport(context.Context) error {
	if s.reverted != nil {
		*s.reverted = true
	}
	return s.revertErr
}

// plainShard can neither select databases nor tell its scope apart.
type plainShard struct{}

func (plainShard) ExportSnapshot(context.Context) ([]byte, error) { return nil, nil }
func (plainShard) ImportSnapshot(context.Context, []byte) error   { return nil }

// keyedShard selects by the logical key behind a "s:" storage prefix and
// treats "floor:<prefix>" records as compaction floors.
type keyedShard struct{ loadShard }

func (keyedShard) SelectionKey(stored []byte) ([]byte, bool) {
	return bytes.CutPrefix(stored, []byte("s:"))
}
func (keyedShard) FloorPrefix(stored []byte) ([]byte, bool) {
	return bytes.CutPrefix(stored, []byte("floor:"))
}

// restoreCatalog restores records, failing as set.
type restoreCatalog struct{ restoreErr error }

func (restoreCatalog) ReadRecord(context.Context) ([]byte, error)    { return nil, nil }
func (c restoreCatalog) RestoreRecord(context.Context, []byte) error { return c.restoreErr }

// removingCatalog also takes a record back, failing as set.
type removingCatalog struct {
	restoreCatalog
	removeErr error
}

func (c removingCatalog) RemoveRecord(context.Context) error { return c.removeErr }

func records(kv ...string) []byte {
	var buf bytes.Buffer
	for _, s := range kv {
		writeUvarintBytes(&buf, []byte(s))
	}
	return buf.Bytes()
}

func TestLoadUnit_RefusalsAndFaults(t *testing.T) {
	ctx := context.Background()
	unit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	dbUnit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}
	storePart := records("default/k", "v")
	for name, tc := range map[string]struct {
		src   StandaloneUnitSource
		fence BackupFence
		data  []byte
		want  string
	}{
		"fence": {
			src:   StandaloneUnitSource{Unit: unit},
			fence: BackupFenceFunc(func(context.Context) (func(), error) { return nil, errCaptureFault }),
			want:  errCaptureFault.Error(),
		},
		"scope check fails": {
			src:  StandaloneUnitSource{Unit: unit, Shard: loadShard{emptyErr: errCaptureFault}},
			want: errCaptureFault.Error(),
		},
		"scope not empty": {
			src:  StandaloneUnitSource{Unit: unit, Shard: loadShard{}},
			want: "not empty",
		},
		"existing shard unit without scope check": {
			src:  StandaloneUnitSource{Unit: unit, Shard: plainShard{}},
			want: "not empty",
		},
		"existing shard unit whose store holds records": {
			src: func() StandaloneUnitSource {
				st := memory.NewStorage()
				_ = st.Set([]byte("default/k"), []byte("v"))
				return StandaloneUnitSource{Unit: unit, Shard: loadShard{empty: true}, Store: st}
			}(),
			want: "not empty",
		},
		"malformed parts": {
			src:  StandaloneUnitSource{Unit: unit},
			data: []byte{0x05},
			want: "unit tenant",
		},
		"store part without a store": {
			src:  StandaloneUnitSource{Unit: unit},
			data: encodeUnitParts(storePart, nil, nil, nil),
			want: "part the target unit does not have",
		},
		"shard unit without a shard part": {
			src:  StandaloneUnitSource{Unit: unit, Shard: loadShard{empty: true}},
			data: encodeUnitParts(nil, nil, nil, nil),
			want: "holds no shard part",
		},
		"truncated store key": {
			src:  StandaloneUnitSource{Unit: unit, Store: memory.NewStorage()},
			data: encodeUnitParts([]byte{0x05}, nil, nil, nil),
			want: "restore",
		},
		"truncated store value": {
			src:  StandaloneUnitSource{Unit: unit, Store: memory.NewStorage()},
			data: encodeUnitParts(append(records("default/k"), 0x05), nil, nil, nil),
			want: "restore",
		},
		"shard import": {
			src:  StandaloneUnitSource{Unit: unit, Store: memory.NewStorage(), Shard: loadShard{empty: true, importErr: errCaptureFault}, Created: true},
			data: encodeUnitParts(storePart, []byte("snap"), nil, nil),
			want: errCaptureFault.Error(),
		},
		"catalog restore, revert fails": {
			src: StandaloneUnitSource{Unit: unit, Shard: loadShard{revertErr: errors.New("revert fault")}, Created: true,
				Catalog: restoreCatalog{restoreErr: errCaptureFault}},
			data: encodeUnitParts(nil, []byte("snap"), []byte("record"), nil),
			want: "revert fault",
		},
		"open databases, catalog cannot remove": {
			src: StandaloneUnitSource{Unit: dbUnit, Store: memory.NewStorage(), DatabasePrefix: dbPrefix, Created: true,
				Catalog: restoreCatalog{}, OpenDatabases: func(context.Context, []string) error { return errCaptureFault }},
			data: encodeUnitParts(storePart, nil, []byte("record"), nil),
			want: "cannot remove the restored record",
		},
		"open databases, catalog remove fails": {
			src: StandaloneUnitSource{Unit: dbUnit, Store: memory.NewStorage(), DatabasePrefix: dbPrefix, Created: true,
				Catalog: removingCatalog{removeErr: errors.New("remove fault")}, OpenDatabases: func(context.Context, []string) error { return errCaptureFault }},
			data: encodeUnitParts(storePart, nil, []byte("record"), nil),
			want: "remove fault",
		},
	} {
		t.Run(name, func(t *testing.T) {
			fence := tc.fence
			if fence == nil {
				fence = openFence()
			}
			err := loadUnit(ctx, tc.src, tc.data, fence)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("loadUnit = %v, want an error naming %q", err, tc.want)
			}
		})
	}

	// A created unit whose databases fail to open takes its catalog record
	// back through a catalog that can remove it.
	err := loadUnit(ctx, StandaloneUnitSource{Unit: dbUnit, Store: memory.NewStorage(), DatabasePrefix: dbPrefix, Created: true,
		Catalog: removingCatalog{}, OpenDatabases: func(context.Context, []string) error { return errCaptureFault }},
		encodeUnitParts(storePart, nil, []byte("record"), nil), openFence())
	if !errors.Is(err, errCaptureFault) || strings.Contains(err.Error(), "remove") {
		t.Fatalf("loadUnit = %v, want only the open fault", err)
	}

	// A shard part that reverts its import does so when a later step fails.
	reverted := false
	err = loadUnit(ctx, StandaloneUnitSource{Unit: unit, Shard: loadShard{reverted: &reverted}, Created: true,
		Catalog: restoreCatalog{restoreErr: errCaptureFault}}, encodeUnitParts(nil, []byte("snap"), []byte("record"), nil), openFence())
	if !errors.Is(err, errCaptureFault) || !reverted {
		t.Fatalf("loadUnit = %v (reverted %v), want the catalog fault and a revert", err, reverted)
	}

	// A database selection from a whole-unit backup leaves the unit's
	// vector namespaces out: they belong to no database, so a target with
	// no vector destination still takes the selected database.
	if err := loadUnit(ctx, StandaloneUnitSource{Unit: dbUnit, Store: memory.NewStorage(), DatabasePrefix: dbPrefix},
		encodeUnitParts(storePart, nil, nil, []byte("vectors")), openFence()); err != nil {
		t.Fatalf("loadUnit of a selected database from a backup holding vectors = %v, want nil", err)
	}
}

func TestImportShard_RefusesAndSelects(t *testing.T) {
	ctx := context.Background()
	unit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	dbUnit := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme", Databases: []string{"default"}}

	if err := importShard(ctx, StandaloneUnitSource{Unit: unit, Shard: plainShard{}}, []byte(shardWholeMarker+"\x05")); err == nil {
		t.Fatal("importShard took a truncated whole-shard snapshot")
	}
	if err := importShard(ctx, StandaloneUnitSource{Unit: dbUnit, Shard: plainShard{}, DatabasePrefix: dbPrefix}, []byte("snap")); err == nil ||
		!strings.Contains(err.Error(), "restore the tenant without databases") {
		t.Fatalf("importShard of a whole snapshot into databases = %v", err)
	}
	if err := importShard(ctx, StandaloneUnitSource{Unit: unit, Shard: plainShard{}}, []byte(shardDatabasesMarker)); err == nil ||
		!strings.Contains(err.Error(), "cannot select databases") {
		t.Fatalf("importShard of database records into a plain shard = %v", err)
	}
	for _, bad := range [][]byte{{0x05}, append(records("k"), 0x05)} {
		data := append([]byte(shardDatabasesMarker), bad...)
		if err := importShard(ctx, StandaloneUnitSource{Unit: unit, Shard: loadShard{}}, data); err == nil {
			t.Fatalf("importShard took malformed records %q", bad)
		}
	}

	// A selection keeps the records whose logical key it names, the floors
	// over its prefixes and the lease bindings of its keys.
	var written []ShardKeyValue
	shard := keyedShard{loadShard{written: &written}}
	binding := lease.TablePrefix + "b/default/k"
	data := append([]byte(shardDatabasesMarker), records(
		"s:default/k", "v1",
		"s:other/k", "v2",
		"raw", "v3",
		"floor:default/", "f1",
		"floor:other/", "f2",
		binding, "\x00\x00\x00\x00\x00\x00\x00\x01",
	)...)
	if err := importShard(ctx, StandaloneUnitSource{Unit: dbUnit, Shard: shard, DatabasePrefix: dbPrefix}, data); err != nil {
		t.Fatalf("importShard: %v", err)
	}
	got := map[string]bool{}
	for _, kv := range written {
		got[string(kv.Key)] = true
	}
	for _, k := range []string{"s:default/k", "floor:default/"} {
		if !got[k] {
			t.Fatalf("selection lost %q: %v", k, got)
		}
	}
	for _, k := range []string{"s:other/k", "raw", "floor:other/"} {
		if got[k] {
			t.Fatalf("selection kept %q: %v", k, got)
		}
	}
}

// failingSink stores nothing: every write fails.
type failingSink struct{ *mapSink }

func (failingSink) Write(context.Context, BackupInfo, map[uint64][]byte, *BackupEnvelope) error {
	return errCaptureFault
}

func TestStandaloneBackup_CreateFaults(t *testing.T) {
	ctx := context.Background()
	unitsService := func(p *LocalUnitProvider, opts ...BackupServiceOption) *BackupService {
		return mustNewBackupService(t, nil, append([]BackupServiceOption{WithStandaloneUnits(p)}, opts...)...).(*BackupService)
	}
	acmeProvider := func() *LocalUnitProvider {
		return NewLocalUnitProvider(openFence(), fixedSources(tenantSource("acme", memory.NewStorage())), "")
	}
	ident := func(b []byte) ([]byte, error) { return append([]byte(nil), b...), nil }
	var ku *BackupTenantKeyUnavailableError
	var ce *BackupCreateError

	svc := unitsService(acmeProvider())
	opts := standaloneOpts(t)
	opts.Encryption = "rot13"
	var inv *BackupInvalidEncryptionError
	if _, err := svc.CreateBackup(ctx, opts); !errors.As(err, &inv) {
		t.Fatalf("unknown encryption = %v, want *BackupInvalidEncryptionError", err)
	}

	lookupFails := acmeProvider().WithTenantKeys(func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault })
	if _, err := unitsService(lookupFails).CreateBackup(ctx, BackupOptions{Destination: "local", Encryption: EncryptionNone}); !errors.As(err, &ku) {
		t.Fatalf("plaintext backup with a failing key lookup = %v, want *BackupTenantKeyUnavailableError", err)
	}
	if _, err := unitsService(lookupFails).CreateBackup(ctx, standaloneOpts(t)); !errors.As(err, &ku) {
		t.Fatalf("backup with a failing key lookup = %v, want *BackupTenantKeyUnavailableError", err)
	}

	unlisted := NewLocalUnitProvider(openFence(), func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }, "")
	if _, err := unitsService(unlisted).CreateBackup(ctx, standaloneOpts(t)); !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("backup when the units cannot be listed = %v", err)
	}

	opts = standaloneOpts(t)
	opts.KeyRef = filepath.Join(t.TempDir(), "missing.key")
	if info, err := svc.CreateBackup(ctx, opts); err == nil || info != nil {
		t.Fatalf("backup under a missing key = %v, %v", info, err)
	}

	// A capture that fails leaves a failed backup on record.
	src := tenantSource("acme", memory.NewStorage())
	src.Catalog = faultCatalog{}
	info, err := unitsService(NewLocalUnitProvider(openFence(), fixedSources(src), "")).CreateBackup(ctx, standaloneOpts(t))
	if !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) || info == nil || info.Status != BackupStatusFailed || info.ErrorMessage == "" {
		t.Fatalf("backup whose capture fails = %+v, %v", info, err)
	}

	// The key resolved at the cut seals the unit; a wrap that fails there
	// fails the backup.
	wrapFails := acmeProvider().WithTenantKeys(func(context.Context, string) (*TenantUnitKey, error) {
		return &TenantUnitKey{KeyID: "k", Wrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }, Unwrap: ident}, nil
	})
	info, err = unitsService(wrapFails).CreateBackup(ctx, standaloneOpts(t))
	if !errors.As(err, &ku) || info == nil || info.Status != BackupStatusFailed {
		t.Fatalf("backup whose tenant key cannot wrap = %+v, %v", info, err)
	}

	info, err = unitsService(acmeProvider(), WithBackupSink(failingSink{newMapSink()})).CreateBackup(ctx, standaloneOpts(t))
	if !errors.Is(err, errCaptureFault) || info == nil || info.Status != BackupStatusFailed {
		t.Fatalf("backup whose sink write fails = %+v, %v", info, err)
	}
}

func TestStandaloneBackup_RestoreFaults(t *testing.T) {
	ctx := context.Background()
	src := newStandaloneNode(t, "acme")
	src.put(t, "default/x", "1", src.system, src.tenants["acme"])
	sink := newMapSink()
	svc := newStandaloneService(t, src, sink)
	info, err := svc.CreateBackup(ctx, standaloneOpts(t))
	if err != nil {
		t.Fatalf("CreateBackup: %v", err)
	}
	target := newStandaloneService(t, newStandaloneNode(t), sink)

	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: "no-such-backup"}); err == nil {
		t.Fatal("RestoreBackup of an unknown backup succeeded")
	}

	artifacts := sink.shards[info.ID]
	var id uint64
	for k := range artifacts {
		id = k
		break
	}
	stored := artifacts[id]
	artifacts[id] = append(append([]byte(nil), stored...), 0x00)
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID, ValidateFirst: true}); err == nil {
		t.Fatal("RestoreBackup validated a tampered unit")
	}
	var vf *BackupVerificationFailedError
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); !errors.As(err, &vf) {
		t.Fatalf("RestoreBackup of a tampered unit = %v, want *BackupVerificationFailedError", err)
	}
	delete(artifacts, id)
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); !errors.As(err, &vf) {
		t.Fatalf("RestoreBackup of a missing unit = %v, want *BackupVerificationFailedError", err)
	}
	artifacts[id] = stored
	if _, err := target.RestoreBackup(ctx, RestoreOptions{BackupID: info.ID}); err != nil {
		t.Fatalf("RestoreBackup of the intact backup: %v", err)
	}
}

// bareUnits hides every method of a unit provider beyond the interface, so
// the service holds no tenant keys through it.
type bareUnits struct{ StandaloneUnitProvider }

func TestLocalUnitProvider_RestoreTargetFaults(t *testing.T) {
	ctx := context.Background()
	failing := func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }
	acme := BackupUnit{Kind: BackupUnitTenant, TenantID: "acme"}
	fresh := BackupUnit{Kind: BackupUnitTenant, TenantID: "fresh"}

	p := NewLocalUnitProvider(openFence(), failing, "")
	if err := p.RestoreUnit(ctx, acme, []byte{0x05}); err == nil {
		t.Fatal("RestoreUnit took malformed unit parts")
	}
	if err := p.RestoreUnit(ctx, acme, encodeUnitParts(nil, nil, nil, nil)); !errors.Is(err, errCaptureFault) {
		t.Fatalf("RestoreUnit = %v, want the sources fault", err)
	}
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets = %v, want the sources fault", err)
	}

	// A tenant already on the target whose databases sat in the shared
	// store does not take a unit captured from a tenant of its own host.
	shared := tenantSource("acme", memory.NewStorage())
	shared.Unit.SharedStore = true
	p = NewLocalUnitProvider(openFence(), fixedSources(shared), "")
	var notEmpty *RestoreTargetNotEmptyError
	if err := p.RestoreUnit(ctx, acme, encodeUnitParts(nil, nil, nil, nil)); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreUnit across store kinds = %v, want *RestoreTargetNotEmptyError", err)
	}
	var nf *BackupUnitNotFoundError
	if err := p.RestoreUnit(ctx, BackupUnit{Kind: BackupUnitSystem}, encodeUnitParts(nil, nil, nil, nil)); !errors.As(err, &nf) {
		t.Fatalf("RestoreUnit of a unit the sources lack = %v, want *BackupUnitNotFoundError", err)
	}

	// A unit the restore would create is checked against the node's claims.
	var claimed []string
	p = NewLocalUnitProvider(openFence(), fixedSources(), "").WithClaimCheck(func(_ context.Context, u BackupUnit) error {
		claimed = append(claimed, u.TenantID)
		if u.TenantID == "acme" {
			return errCaptureFault
		}
		return nil
	})
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{fresh}, false); err != nil || len(claimed) != 1 {
		t.Fatalf("CheckRestoreTargets of a free id = %v (claims %v)", err, claimed)
	}
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{fresh, acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets of a claimed id = %v, want the claim's refusal", err)
	}

	// An existing shard unit whose scope cannot be checked is refused.
	src := tenantSource("acme", nil)
	src.Shard = loadShard{emptyErr: errCaptureFault}
	p = NewLocalUnitProvider(openFence(), fixedSources(src), "")
	if err := p.CheckRestoreTargets(ctx, []BackupUnit{acme}, false); !errors.Is(err, errCaptureFault) {
		t.Fatalf("CheckRestoreTargets = %v, want the scope fault", err)
	}
}

func TestLocalUnitProvider_RestoreAuditRefusals(t *testing.T) {
	ctx := context.Background()
	p := NewLocalUnitProvider(openFence(), fixedSources(), "")
	if err := p.RestoreAudit(ctx, nil); err != nil {
		t.Fatalf("RestoreAudit of no trail = %v", err)
	}
	var re *BackupRestoreError
	if err := p.RestoreAudit(ctx, []byte("trail")); !errors.As(err, &re) {
		t.Fatalf("RestoreAudit on a node without a trail = %v, want *BackupRestoreError", err)
	}
	p = NewLocalUnitProvider(openFence(), fixedSources(), filepath.Join(t.TempDir(), "audit.trail"))
	if err := p.RestoreAudit(ctx, []byte("trail")); err != nil {
		t.Fatalf("RestoreAudit = %v", err)
	}
	var notEmpty *RestoreTargetNotEmptyError
	if err := p.RestoreAudit(ctx, []byte("again")); !errors.As(err, &notEmpty) {
		t.Fatalf("RestoreAudit over a trail = %v, want *RestoreTargetNotEmptyError", err)
	}
}

func TestBackupService_TenantUnitKeyRefusals(t *testing.T) {
	ctx := context.Background()
	ident := func(b []byte) ([]byte, error) { return append([]byte(nil), b...), nil }
	service := func(keys TenantUnitKeyFunc) *BackupService {
		p := NewLocalUnitProvider(openFence(), fixedSources(tenantSource("acme", memory.NewStorage())), "")
		if keys != nil {
			p = p.WithTenantKeys(keys)
		}
		return mustNewBackupService(t, nil, WithStandaloneUnits(p)).(*BackupService)
	}
	mu := backupManifestUnit{Kind: BackupUnitTenant, TenantID: "acme", WrappedDEK: make([]byte, dekLength)}
	var ku *BackupTenantKeyUnavailableError

	bare := mustNewBackupService(t, nil, WithStandaloneUnits(bareUnits{NewLocalUnitProvider(openFence(), fixedSources(), "")})).(*BackupService)
	if key, err := bare.tenantUnitKey(ctx, "acme"); key != nil || err != nil {
		t.Fatalf("tenantUnitKey without tenant keys = %v, %v", key, err)
	}

	for name, keys := range map[string]TenantUnitKeyFunc{
		"lookup fails": func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault },
		"unavailable": func(context.Context, string) (*TenantUnitKey, error) {
			return nil, &BackupTenantKeyUnavailableError{TenantID: "acme"}
		},
		"no unwrap": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident}, nil
		},
		"unwrap fails": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }}, nil
		},
		"unwrapped key is no AES key": func(context.Context, string) (*TenantUnitKey, error) {
			return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: func([]byte) ([]byte, error) { return []byte("short"), nil }}, nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			if gcm, err := service(keys).openTenantUnitKey(ctx, mu); gcm != nil || !errors.As(err, &ku) || ku.TenantID != "acme" {
				t.Fatalf("openTenantUnitKey = %v, %v; want *BackupTenantKeyUnavailableError", gcm, err)
			}
		})
	}
	strict := func(context.Context, string) (*TenantUnitKey, error) {
		return &TenantUnitKey{KeyID: "k", Wrap: ident, Unwrap: ident}, nil
	}
	if gcm, err := service(strict).openTenantUnitKey(ctx, mu); err != nil || gcm == nil {
		t.Fatalf("openTenantUnitKey = %v, %v", gcm, err)
	}

	if _, err := tenantEnvelope(&TenantUnitKey{Wrap: func([]byte) ([]byte, error) { return nil, errCaptureFault }}, "acme"); !errors.As(err, &ku) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("tenantEnvelope with a failing wrap = %v", err)
	}

	// A plaintext backup is checked against every tenant it selects.
	lookupFails := func(context.Context, string) (*TenantUnitKey, error) { return nil, errCaptureFault }
	if err := service(lookupFails).refuseStrictPlaintext(ctx, BackupOptions{}); !errors.As(err, &ku) {
		t.Fatalf("refuseStrictPlaintext with a failing key lookup = %v", err)
	}
	var nf *BackupUnitNotFoundError
	if err := service(strict).refuseStrictPlaintext(ctx, BackupOptions{Tenants: []string{"nobody"}}); !errors.As(err, &nf) {
		t.Fatalf("refuseStrictPlaintext of an unknown tenant = %v", err)
	}
	failing := NewLocalUnitProvider(openFence(), func(context.Context, []BackupUnit) ([]StandaloneUnitSource, error) { return nil, errCaptureFault }, "")
	svc := mustNewBackupService(t, nil, WithStandaloneUnits(failing)).(*BackupService)
	var ce *BackupCreateError
	if err := svc.refuseStrictPlaintext(ctx, BackupOptions{}); !errors.As(err, &ce) || !errors.Is(err, errCaptureFault) {
		t.Fatalf("refuseStrictPlaintext when the units cannot be listed = %v", err)
	}
}
