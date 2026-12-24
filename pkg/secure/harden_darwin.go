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

//go:build darwin

package secure

import "golang.org/x/sys/unix"

// inspectionHardeningSupported reports that macOS has a mechanism.
const inspectionHardeningSupported = true

// inspectionMechanism names the mechanism in logs and errors.
const inspectionMechanism = "ptrace(PT_DENY_ATTACH)"

// denyProcessInspection refuses every later debugger attach. The kernel
// terminates a process that is already being traced when this runs, which is
// the case AllowProcessInspectionEnv exists for.
func denyProcessInspection() error {
	return unix.PtraceDenyAttach()
}

// tracerPID reports no tracer. On macOS there is nothing to ask afterwards:
// PT_DENY_ATTACH terminates a process that is already being traced, so a
// process still running after denyProcessInspection is not traced.
func tracerPID() (int, error) { return 0, nil }
