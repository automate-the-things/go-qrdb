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

//go:build !linux && !darwin

package secure

// inspectionHardeningSupported reports that this platform has no mechanism.
// Windows has no per-process equivalent of PR_SET_DUMPABLE or PT_DENY_ATTACH:
// any process holding PROCESS_VM_READ on this one can read its memory, and
// that right is governed by the process's security descriptor and the reader's
// privileges, not by anything this process can switch off for itself.
const inspectionHardeningSupported = false

// inspectionMechanism names the (absent) mechanism in logs.
const inspectionMechanism = "none"

// denyProcessInspection is never reached on this platform: HardenProcess
// checks inspectionHardeningSupported first and logs instead.
func denyProcessInspection() error { return nil }

// tracerPID is never reached on this platform, for the same reason.
func tracerPID() (int, error) { return 0, nil }
