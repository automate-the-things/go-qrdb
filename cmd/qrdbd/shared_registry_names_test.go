package main

import (
	"slices"
	"sync/atomic"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/server"
)

// TestRegistryNames covers the shared-name probe's view of the database
// registry: nil before start-up stores one, and the registry's names after,
// including a Store made after the probe was built (the start-up order).
func TestRegistryNames(t *testing.T) {
	t.Run("empty pointer returns nil", func(t *testing.T) {
		var p atomic.Pointer[server.DatabaseServiceRegistry]
		if got := registryNames(&p)(); got != nil {
			t.Fatalf("registryNames() = %v, want nil", got)
		}
	})

	t.Run("stored registry lists its databases", func(t *testing.T) {
		var p atomic.Pointer[server.DatabaseServiceRegistry]
		reg := server.NewDatabaseServiceRegistry("app")
		reg.Register("orders", &server.DatabaseServices{})
		p.Store(reg)
		if got := registryNames(&p)(); !slices.Contains(got, "orders") {
			t.Fatalf("registryNames() = %v, want it to contain %q", got, "orders")
		}
	})

	t.Run("sees a store made after it was built", func(t *testing.T) {
		var p atomic.Pointer[server.DatabaseServiceRegistry]
		names := registryNames(&p)
		if got := names(); got != nil {
			t.Fatalf("before Store: names() = %v, want nil", got)
		}
		reg := server.NewDatabaseServiceRegistry("app")
		reg.Register("orders", &server.DatabaseServices{})
		p.Store(reg)
		if got := names(); !slices.Contains(got, "orders") {
			t.Fatalf("after Store: names() = %v, want it to contain %q", got, "orders")
		}
	})
}
