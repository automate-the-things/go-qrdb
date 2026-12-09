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
// the compliance trail opens only once it holds the backup's records,
// and no listener opens until the audit, system and tenant parts are all
// in. A boot that opened its listeners (or its trail) earlier would
// record the events below in another order.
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

	prevFault, prevDone := bootRestoreFault, bootRestoreDone
	t.Cleanup(func() { bootRestoreFault, bootRestoreDone = prevFault, prevDone })
	// bootRestoreFault runs once the compliance trail is open.
	bootRestoreFault = func() error {
		if got, err := os.ReadFile(trailPath); err != nil || !bytes.HasPrefix(got, trail) {
			t.Errorf("trail when it opened = %q, %v; want the backup's records first", got, err)
		}
		record("trail-open")
		return nil
	}
	bootRestoreDone = func() { record("restore-complete") }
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
	if want := []string{"trail-open", "restore-complete", "serving"}; !reflect.DeepEqual(events, want) {
		t.Fatalf("boot events = %v, want %v", events, want)
	}
}
