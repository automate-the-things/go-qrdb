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

package standalone

import (
	"errors"
	"strings"
	"testing"

	qrdbconfig "github.com/jeremyhahn/go-qrdb/pkg/config"
	"github.com/jeremyhahn/go-qrdb/sdk/go/transport"
)

// TestNewServer_WatchOffRefusesTheClientsWatchesAndLocks: Watch.Enabled false
// refuses the two services that need a watch, naming the key, and leaves the
// others served.
func TestNewServer_WatchOffRefusesTheClientsWatchesAndLocks(t *testing.T) {
	srv := newWatchConfigServer(t, qrdbconfig.WatchConfig{Enabled: qrdbconfig.BoolPtr(false)})
	client := srv.Client()

	_, watchErr := client.Watch().WatchPrefix(t.Context(), "w/", transport.WatchOptions{})
	_, lockErr := client.Lock().LockTryLock(t.Context(), &transport.LockAcquireRequest{Key: "l", HolderID: "a", TTL: 30})
	for call, err := range map[string]error{"WatchPrefix": watchErr, "LockTryLock": lockErr} {
		var unsupported *transport.CapabilityUnsupportedError
		if !errors.As(err, &unsupported) {
			t.Errorf("%s with watch off: err = %v (%T), want *transport.CapabilityUnsupportedError", call, err, err)
			continue
		}
		if !strings.Contains(err.Error(), "watch.enabled: false") {
			t.Errorf("%s refusal %q does not name watch.enabled", call, err)
		}
	}

	report, err := client.Admin().Capabilities(t.Context())
	if err != nil {
		t.Fatalf("Capabilities: %v", err)
	}
	if report.Watch || report.Lock || !report.Lease || !report.MVCC {
		t.Errorf("report with watch off: watch=%v lock=%v lease=%v mvcc=%v, want only lease and mvcc", report.Watch, report.Lock, report.Lease, report.MVCC)
	}

	if _, err := client.Lease().LeaseGrant(t.Context(), 60); err != nil {
		t.Errorf("LeaseGrant with watch off: %v", err)
	}
	if _, err := client.MVCC().CurrentRevision(t.Context()); err != nil {
		t.Errorf("CurrentRevision with watch off: %v", err)
	}
}

// TestNewServer_ServesLocksByDefault: a config that says nothing about the
// watch service turns nothing off.
func TestNewServer_ServesLocksByDefault(t *testing.T) {
	srv := newWatchConfigServer(t, qrdbconfig.WatchConfig{})
	if _, err := srv.Client().Lock().LockTryLock(t.Context(), &transport.LockAcquireRequest{Key: "l", HolderID: "a", TTL: 30}); err != nil {
		t.Fatalf("LockTryLock: %v", err)
	}
}
