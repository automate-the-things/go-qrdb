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

package main

import (
	"bytes"
	"os"
	"slices"
	"sync"
	"syscall"
	"testing"
)

// A standalone boot restore imports every part before the node serves: the
// compliance trail opens only once the audit and system parts are in, on the
// backup's records, and no listener, the member join listener included, opens
// before it. A boot that opened its trail or a listener earlier would record
// the events below in another order.
func TestBootRestore_ListenersOpenAfterTheFullRestore(t *testing.T) {
	backupDir, keyDir, trail := seedBootRestoreBackup(t)

	var mu sync.Mutex
	var events []string
	record := func(e string) {
		mu.Lock()
		defer mu.Unlock()
		events = append(events, e)
	}

	prevOpened, prevDone, prevJoin := bootRestoreTrailOpened, bootRestoreDone, clusterJoinStarted
	t.Cleanup(func() {
		bootRestoreTrailOpened, bootRestoreDone, clusterJoinStarted = prevOpened, prevDone, prevJoin
	})
	bootRestoreDone = func() { record("restore-complete") }
	clusterJoinStarted = func() { record("join-listener") }
	serving := servingHook(t)
	inner := serverServing
	serverServing = func() {
		record("serving")
		inner()
	}

	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
		// An attempt that lost a port may have restored its directory.
		dataDir := t.TempDir()
		mu.Lock()
		events = nil
		mu.Unlock()
		bootRestoreTrailOpened = func() {
			if got, err := os.ReadFile(complianceAuditPath(dataDir)); err != nil || !bytes.HasPrefix(got, trail) {
				t.Errorf("trail when it opened = %q, %v; want the backup's records first", got, err)
			}
			record("trail-open")
		}
		f := standaloneStartFlags(dataDir, p, "")
		f.backupDir, f.backupKeyDir, f.restoreBackupID = backupDir, keyDir, "boot"
		return runStartLaunch(t, f, hookFired(serving))
	})
	if err := signalUntilReturn(t, done, syscall.SIGTERM); err != nil {
		t.Fatalf("boot restore = %v, want a node that serves and stops cleanly", err)
	}
	resetSignalHandlers(syscall.SIGINT, syscall.SIGTERM)

	mu.Lock()
	defer mu.Unlock()
	if want := []string{"restore-complete", "trail-open", "join-listener", "serving"}; !slices.Equal(events, want) {
		t.Fatalf("boot events = %v, want %v", events, want)
	}
}
