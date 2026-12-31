package main

import (
	"bytes"
	"os"
	"reflect"
	"sync"
	"syscall"
	"testing"
)

// A standalone boot restore imports every part before the node serves:
// the compliance trail opens only once the audit, system and tenant parts
// are all in, on the backup's records, and no listener -- the member join
// listener included -- opens before it. A boot that opened its trail or a
// listener earlier would record the events below in another order.
func TestBootRestore_ListenersOpenAfterTheFullRestore(t *testing.T) {
	backupDir, keyDir, trail := seedBootRestoreBackup(t)
	dataDir := t.TempDir()
	trailPath := complianceAuditPath(dataDir)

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
	bootRestoreTrailOpened = func() {
		if got, err := os.ReadFile(trailPath); err != nil || !bytes.HasPrefix(got, trail) {
			t.Errorf("trail when it opened = %q, %v; want the backup's records first", got, err)
		}
		record("trail-open")
	}
	bootRestoreDone = func() { record("restore-complete") }
	clusterJoinStarted = func() { record("join-listener") }
	serving := servingHook(t)
	inner := serverServing
	serverServing = func() {
		record("serving")
		inner()
	}

	done := startDaemon(t, func(p daemonPorts) daemonLaunch {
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
	if want := []string{"restore-complete", "trail-open", "join-listener", "serving"}; !reflect.DeepEqual(events, want) {
		t.Fatalf("boot events = %v, want %v", events, want)
	}
}
