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
	"net"
	"testing"

	"github.com/jeremyhahn/go-qrdb/pkg/clusterenroll"
)

// This file carries NO build constraint and must not acquire one. Its helpers
// are called from bootstrap_test.go, cmd_test.go and enrollment_resume_test.go
// (unconstrained) as well as from coverage_backfill_test.go,
// coverage_final_test.go and coverage_gaps_test.go (`!integration`), so its
// constraint has to be the union of both, which is none (AGENTS.md, "Build
// constraints on test files").

// noiseServed reports whether this runtime serves the Noise NK enrollment
// method. In FIPS 140-3 mode it does not, and the daemon's enrollment surface
// is the approved methods alone -- see pkg/clusterenroll's fips.go.
func noiseServed() bool { return clusterenroll.NoiseAvailable() }

// deadTCPPort returns a loopback TCP port that nothing is listening on: it
// binds one, reads the number and closes it, so a dial to it is refused rather
// than dropped. A hard-coded number would be a port some other pipeline on the
// same host may hold (go-qrdb#313).
func deadTCPPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", net.JoinHostPort(testBindHost, "0"))
	if err != nil {
		t.Fatalf("reserve a port: %v", err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	if err := l.Close(); err != nil {
		t.Fatalf("release the port: %v", err)
	}
	return port
}
