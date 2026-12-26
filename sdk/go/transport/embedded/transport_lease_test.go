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

package embedded

import (
	"context"
	"errors"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// leaseCalls drives every lease verb of tr once.
func leaseCalls(tr *Transport) map[string]func() error {
	ctx := context.Background()
	return map[string]func() error{
		"LeaseGrant":      func() error { _, err := tr.LeaseGrant(ctx, 60); return err },
		"LeaseRevoke":     func() error { return tr.LeaseRevoke(ctx, 42) },
		"LeaseKeepAlive":  func() error { _, err := tr.LeaseKeepAlive(ctx, 42); return err },
		"LeaseTimeToLive": func() error { _, err := tr.LeaseTimeToLive(ctx, 42); return err },
		"LeaseList":       func() error { _, err := tr.LeaseList(ctx); return err },
	}
}

// Every verb answers a transport built without a lease service with the
// typed wiring-defect error.
func TestEmbeddedLease_NilServiceIsTyped(t *testing.T) {
	for name, call := range leaseCalls(newExtTransport(t)) {
		var ne *NilServiceError
		if err := call(); !errors.As(err, &ne) {
			t.Errorf("%s: err = %T (%v), want *NilServiceError", name, err, err)
		}
	}
}

// Every verb on a closed transport is refused with *transport.ClosedError
// before it reaches the service.
func TestEmbeddedLease_ClosedIsRefused(t *testing.T) {
	for name, call := range leaseCalls(closedExtTransport(t, WithLeaseService(&mockLeaseService{}))) {
		var ce *transport.ClosedError
		if err := call(); !errors.As(err, &ce) {
			t.Errorf("%s: err = %T (%v), want *transport.ClosedError", name, err, err)
		}
	}
}

// A service failure reaches the caller with the service's error still in
// its chain, from every verb.
func TestEmbeddedLease_ServiceErrorPropagates(t *testing.T) {
	failOne := func(context.Context, int64) (*lease.Lease, error) { return nil, errSentinel }
	tr := newExtTransport(t, WithLeaseService(&mockLeaseService{
		grantFn:     failOne,
		revokeFn:    func(context.Context, int64) error { return errSentinel },
		keepAliveFn: failOne,
		ttlFn:       failOne,
		leasesFn:    func(context.Context) ([]*lease.Lease, error) { return nil, errSentinel },
	}))
	for name, call := range leaseCalls(tr) {
		if err := call(); !errors.Is(err, errSentinel) {
			t.Errorf("%s: err = %v, want the service's error", name, err)
		}
	}
}

// Each lease verb reached through Request carries its typed request to the
// service and decodes the service's answer into the caller's response.
func TestEmbeddedLease_Dispatch(t *testing.T) {
	var revoked int64
	tr := newExtTransport(t, WithLeaseService(&mockLeaseService{
		revokeFn: func(_ context.Context, id int64) error {
			revoked = id
			return nil
		},
	}))
	ctx := context.Background()

	t.Run("Grant", func(t *testing.T) {
		var resp *transport.LeaseInfo
		if err := tr.Request(ctx, "LeaseGrant", &leaseGrantRequest{TTL: 60}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || resp.ID != 42 || resp.TTL != 60 {
			t.Fatalf("resp = %+v, want ID 42 TTL 60", resp)
		}
	})
	t.Run("Revoke", func(t *testing.T) {
		if err := tr.Request(ctx, "LeaseRevoke", &leaseRevokeRequest{LeaseID: 7}, nil); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if revoked != 7 {
			t.Fatalf("service revoked %d, want 7", revoked)
		}
	})
	t.Run("KeepAlive", func(t *testing.T) {
		var resp *transport.LeaseInfo
		if err := tr.Request(ctx, "LeaseKeepAlive", &leaseKeepAliveRequest{LeaseID: 7}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || resp.ID != 7 {
			t.Fatalf("resp = %+v, want ID 7", resp)
		}
	})
	t.Run("TimeToLive", func(t *testing.T) {
		var resp *transport.LeaseInfo
		if err := tr.Request(ctx, "LeaseTimeToLive", &leaseTimeToLiveRequest{LeaseID: 7}, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if resp == nil || resp.ID != 7 {
			t.Fatalf("resp = %+v, want ID 7", resp)
		}
	})
	t.Run("List", func(t *testing.T) {
		var resp []*transport.LeaseInfo
		if err := tr.Request(ctx, "LeaseList", nil, &resp); err != nil {
			t.Fatalf("dispatch: %v", err)
		}
		if len(resp) != 2 {
			t.Fatalf("got %d leases, want 2", len(resp))
		}
	})
}
