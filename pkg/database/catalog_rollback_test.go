package database

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore"
)

// casHookStore is a faultStore whose CompareAndSwap on a root claim runs
// hook instead of the swap, so a test can fail the claim commit or make it
// find its pending claim gone.
type casHookStore struct {
	*faultStore
	hook func(ctx context.Context, key string) (bool, error)
}

func (s *casHookStore) CompareAndSwap(ctx context.Context, key string, expected, value []byte) (bool, error) {
	if s.hook != nil && strings.HasPrefix(key, RootClaimKeyPrefix) {
		return s.hook(ctx, key)
	}
	return s.faultStore.CompareAndSwap(ctx, key, expected, value)
}

func newCASHookCatalog(t *testing.T) (*KVCatalog, *casHookStore, *faultStore) {
	t.Helper()
	system := &casHookStore{faultStore: newFaultStore()}
	home := newFaultStore()
	homes := &faultHomes{homes: map[string]kvstore.KVStore{"iso": home}}
	cat, err := NewKVCatalog(system, homes)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	return cat, system, home
}

func TestKVCatalog_CreateRollsBackWhenTheClaimCommitFails(t *testing.T) {
	ctx := context.Background()
	boom := errors.New("claim commit down")
	app := DatabaseMeta{ID: "test-id", TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory}
	claimKey := rootClaimKey("iso", "i1")
	recordKey := CatalogKey("iso", "app")
	isWrite := func(err error) bool { var e *CatalogWriteError; return errors.As(err, &e) }

	tests := []struct {
		name       string
		setup      func(system *casHookStore, home *faultStore)
		want       func(error) bool
		wantRecord bool
		wantClaim  bool
	}{
		{
			name: "record and claim removed",
			setup: func(system *casHookStore, _ *faultStore) {
				system.hook = func(context.Context, string) (bool, error) { return false, boom }
			},
			want: func(err error) bool { return errors.Is(err, boom) && isWrite(err) },
		},
		{
			name: "record delete fails keeps record and claim",
			setup: func(system *casHookStore, home *faultStore) {
				system.hook = func(context.Context, string) (bool, error) { return false, boom }
				home.failOn("CompareAndDelete", recordKey, errors.New("record delete down"))
			},
			want: func(err error) bool {
				return errors.Is(err, boom) && strings.Contains(err.Error(), "record delete down")
			},
			wantRecord: true,
			wantClaim:  true,
		},
		{
			name: "claim release fails keeps the claim",
			setup: func(system *casHookStore, _ *faultStore) {
				system.hook = func(context.Context, string) (bool, error) { return false, boom }
				system.failOn("Delete", RootClaimKeyPrefix, errors.New("release down"))
			},
			want: func(err error) bool {
				return errors.Is(err, boom) && strings.Contains(err.Error(), "release down")
			},
			wantClaim: true,
		},
		{
			name: "record replaced meanwhile is left with its claim",
			setup: func(system *casHookStore, home *faultStore) {
				system.hook = func(ctx context.Context, _ string) (bool, error) {
					other, _ := json.Marshal(DatabaseMeta{TenantID: "iso", Name: "app", Incarnation: "i2", Backend: BackendMemory})
					if err := home.MemoryKVStore.Put(ctx, recordKey, other); err != nil {
						return false, err
					}
					return false, boom
				}
			},
			want:       func(err error) bool { return errors.Is(err, boom) },
			wantRecord: true,
			wantClaim:  true,
		},
		{
			name: "reaped claim rewrite fails",
			setup: func(system *casHookStore, _ *faultStore) {
				system.hook = func(ctx context.Context, key string) (bool, error) {
					if err := system.MemoryKVStore.Delete(ctx, key); err != nil {
						return false, err
					}
					return false, nil
				}
				system.failOn("PutIfAbsent", RootClaimKeyPrefix, boom)
			},
			want: func(err error) bool { return errors.Is(err, boom) && isWrite(err) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cat, system, home := newCASHookCatalog(t)
			tt.setup(system, home)
			err := cat.Create(ctx, app)
			if !tt.want(err) {
				t.Fatalf("Create err = %v (%T), not the expected failure", err, err)
			}
			record, gerr := home.MemoryKVStore.Get(ctx, recordKey)
			if gerr != nil {
				t.Fatal(gerr)
			}
			if (record != nil) != tt.wantRecord {
				t.Fatalf("record present = %v, want %v", record != nil, tt.wantRecord)
			}
			claim, gerr := system.MemoryKVStore.Get(ctx, claimKey)
			if gerr != nil {
				t.Fatal(gerr)
			}
			if (claim != nil) != tt.wantClaim {
				t.Fatalf("claim present = %v, want %v", claim != nil, tt.wantClaim)
			}
		})
	}
}

func TestKVCatalog_CreateRewritesAClaimReapedBeforeItsCommit(t *testing.T) {
	ctx := context.Background()
	cat, system, home := newCASHookCatalog(t)
	system.hook = func(ctx context.Context, key string) (bool, error) {
		if err := system.MemoryKVStore.Delete(ctx, key); err != nil {
			return false, err
		}
		return false, nil
	}
	app := DatabaseMeta{ID: "test-id", TenantID: "iso", Name: "app", Incarnation: "i1", Backend: BackendMemory}
	if err := cat.Create(ctx, app); err != nil {
		t.Fatalf("Create: %v", err)
	}
	data, err := system.MemoryKVStore.Get(ctx, rootClaimKey("iso", "i1"))
	if err != nil {
		t.Fatal(err)
	}
	claim, err := decodeRootClaim("claim", data)
	if err != nil {
		t.Fatalf("decodeRootClaim: %v", err)
	}
	if claim.State != claimCommitted {
		t.Fatalf("claim state = %q, want %q", claim.State, claimCommitted)
	}
	if record, err := home.MemoryKVStore.Get(ctx, CatalogKey("iso", "app")); err != nil || record == nil {
		t.Fatalf("record = %v, %v; want the created record", record, err)
	}
}
