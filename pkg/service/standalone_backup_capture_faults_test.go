package service

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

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
