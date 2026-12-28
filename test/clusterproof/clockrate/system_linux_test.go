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

//go:build clusterproof && linux

package clockrate

import (
	"testing"
)

// These tests only read: a unit test never changes the host's clock rate.

func TestSystemBootID(t *testing.T) {
	id, err := System{}.BootID()
	if err != nil {
		t.Fatal(err)
	}
	// A boot ID is a UUID, read without its trailing newline.
	if len(id) != 36 || id[8] != '-' {
		t.Fatalf("boot id = %q", id)
	}
	again, err := System{}.BootID()
	if err != nil || again != id {
		t.Fatalf("boot id changed: %q, %v", again, err)
	}
}

func TestSystemReadsRateAndCapability(t *testing.T) {
	r, err := System{}.Rate()
	if err != nil {
		t.Fatal(err)
	}
	if r.Tick < NominalTick*9/10 || r.Tick > NominalTick*11/10 {
		t.Fatalf("tick %d outside the kernel's range", r.Tick)
	}
	if _, err := (System{}).SysTime(); err != nil {
		t.Fatal(err)
	}
	// The harness kernel is refused whatever the capability says.
	id, err := System{}.BootID()
	if err != nil {
		t.Fatal(err)
	}
	if err := Check(System{}, id); err != ErrHarnessKernel {
		t.Fatalf("Check(own kernel) = %v, want ErrHarnessKernel", err)
	}
}
