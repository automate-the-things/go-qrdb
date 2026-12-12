package server

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/service"
)

// failingNamespaceLister fails every namespace listing.
type failingNamespaceLister struct {
	service.VectorService
	err   error
	calls int
}

func (f *failingNamespaceLister) ListNamespaces(context.Context, *service.ListNamespacesRequest) (*service.ListNamespacesResponse, error) {
	f.calls++
	return nil, f.err
}

func TestVectorNamespaceLister_NoVectorServiceListsNothing(t *testing.T) {
	names, err := VectorNamespaceLister(nil)(context.Background(), "acme")
	if err != nil || names != nil {
		t.Fatalf("lister without a vector service = %q, %v; want nothing", names, err)
	}
}

func TestVectorNamespaceLister_ReturnsTheListingError(t *testing.T) {
	boom := errors.New("vector store unavailable")
	svc := &failingNamespaceLister{err: boom}
	names, err := VectorNamespaceLister(svc)(context.Background(), "acme")
	if !errors.Is(err, boom) || names != nil {
		t.Fatalf("lister over a failing service = %q, %v; want %v", names, err, boom)
	}
	if svc.calls != 1 {
		t.Fatalf("ListNamespaces called %d times, want 1", svc.calls)
	}
}

func TestDatabaseSelectionPrefixes_EmptyNamespaceSelectsNothing(t *testing.T) {
	// An empty namespace would prefix every key in the store; it must
	// select nothing rather than the whole keyspace.
	if ps := DatabaseSelectionPrefixes(""); ps != nil {
		t.Fatalf("DatabaseSelectionPrefixes(\"\") = %q; want nil", ps)
	}
}
