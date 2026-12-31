package database

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/kvstore/kvstoretest"
)

// newMemoryListingManager returns a manager on f whose catalog holds metas,
// each record exactly as given, and whose local node is local.
func newMemoryListingManager(t *testing.T, f BackendFactory, local string, metas ...DatabaseMeta) *Manager {
	t.Helper()
	m := newDescribingManager(t, f)
	cat, err := NewKVCatalog(kvstoretest.NewGuardedMemoryStore(), nil)
	if err != nil {
		t.Fatalf("NewKVCatalog: %v", err)
	}
	m.SetCatalog(cat)
	m.SetLocalNode(local)
	for _, meta := range metas {
		if meta.ID == "" {
			meta.ID = "id-" + meta.Name
		}
		if meta.Incarnation == "" {
			meta.Incarnation = "i-" + meta.Name
		}
		if err := cat.Create(context.Background(), meta); err != nil {
			t.Fatalf("record %s: %v", meta.Name, err)
		}
	}
	return m
}

func TestNodeMemoryDatabases_NilManager(t *testing.T) {
	got, err := NodeMemoryDatabases(context.Background(), nil)
	if got != nil || err != nil {
		t.Fatalf("NodeMemoryDatabases(nil) = %v, %v; want nothing", got, err)
	}
}

// TestNodeMemoryDatabases_ListsLocalMemoryStores: every database whose
// store, or whose Raft group's state, lives in memory on this node is
// named once, sorted; on-disk stores and memory stores pinned to another
// node are not.
func TestNodeMemoryDatabases_ListsLocalMemoryStores(t *testing.T) {
	f := &migrationFactory{
		bindings: map[string]*Binding{
			"mem":  {TenantID: "acme", Database: "mem", Backend: BackendMemory},
			"peb":  {TenantID: "acme", Database: "peb", Backend: BackendPebble},
			"here": {TenantID: "acme", Database: "here", Backend: BackendMemory},
			"away": {TenantID: "acme", Database: "away", Backend: BackendMemory},
		},
		described: map[string]*Binding{
			// Only the described binding says this group's state is in
			// memory: its record carries no Raft block.
			"grp":   {TenantID: "acme", Database: "grp", Backend: BackendRaft, Raft: &RaftBinding{StateStorage: BackendMemory}},
			"rdisk": {TenantID: "acme", Database: "rdisk", Backend: BackendRaft, Raft: &RaftBinding{StateStorage: BackendPebble}},
		},
	}
	metas := []DatabaseMeta{
		{Name: "mem", TenantID: "acme", Backend: BackendMemory},
		{Name: "peb", TenantID: "acme", Backend: BackendPebble},
		{Name: "here", TenantID: "acme", Backend: BackendMemory, OwnerNode: "node-a"},
		{Name: "away", TenantID: "acme", Backend: BackendMemory, OwnerNode: "node-b"},
		{Name: "grp", TenantID: "acme", Backend: BackendRaft},
		{Name: "rdisk", TenantID: "acme", Backend: BackendRaft, Raft: &DatabaseRaftConfig{StateStorage: BackendPebble}},
		// Only the record says this group's state is in memory: the
		// factory describes no binding for it.
		{Name: "rmem", TenantID: "globex", Backend: BackendRaft, Raft: &DatabaseRaftConfig{StateStorage: BackendMemory}},
		// A memory record the factory resolves no binding for.
		{Name: "orphan", TenantID: "globex", Backend: BackendMemory},
	}

	m := newMemoryListingManager(t, f, "node-a", metas...)
	got, err := NodeMemoryDatabases(context.Background(), m)
	if err != nil {
		t.Fatalf("NodeMemoryDatabases: %v", err)
	}
	want := []string{"acme/grp", "acme/here", "acme/mem", "globex/orphan", "globex/rmem"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeMemoryDatabases = %v, want %v", got, want)
	}

	// A node with no identity cannot tell its stores from another node's:
	// the pinned record is listed too.
	m = newMemoryListingManager(t, f, "", metas...)
	got, err = NodeMemoryDatabases(context.Background(), m)
	if err != nil {
		t.Fatalf("NodeMemoryDatabases (no local node): %v", err)
	}
	want = []string{"acme/away", "acme/grp", "acme/here", "acme/mem", "globex/orphan", "globex/rmem"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("NodeMemoryDatabases (no local node) = %v, want %v", got, want)
	}
}

// TestNodeMemoryDatabases_UnresolvedRecordRefuses: a record whose binding
// cannot be resolved refuses the listing instead of leaving it out.
func TestNodeMemoryDatabases_UnresolvedRecordRefuses(t *testing.T) {
	cause := errors.New("binding unreadable")
	f := &migrationFactory{errs: map[string]error{"mem": cause}}
	m := newMemoryListingManager(t, f, "node-a", DatabaseMeta{Name: "mem", TenantID: "acme", Backend: BackendMemory})
	got, err := NodeMemoryDatabases(context.Background(), m)
	unresolved, ok := errors.AsType[*RecordRootUnresolvedError](err)
	if !ok || unresolved.Name != "mem" || !errors.Is(err, cause) {
		t.Fatalf("NodeMemoryDatabases = %v, %v; want *RecordRootUnresolvedError for mem wrapping the cause", got, err)
	}
	if got != nil {
		t.Fatalf("NodeMemoryDatabases listed %v beside its error", got)
	}
}

// TestNodeMemoryDatabases_DescribeErrorRefuses: a Raft record the factory
// cannot describe refuses the listing.
func TestNodeMemoryDatabases_DescribeErrorRefuses(t *testing.T) {
	cause := errors.New("group unreadable")
	f := &migrationFactory{descErr: cause}
	m := newMemoryListingManager(t, f, "node-a", DatabaseMeta{Name: "grp", TenantID: "acme", Backend: BackendRaft})
	got, err := NodeMemoryDatabases(context.Background(), m)
	if _, ok := errors.AsType[*RecordRootUnresolvedError](err); !ok || !errors.Is(err, cause) {
		t.Fatalf("NodeMemoryDatabases = %v, %v; want *RecordRootUnresolvedError wrapping the cause", got, err)
	}
}
