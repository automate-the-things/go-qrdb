package service

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/storage/memory"
)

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
