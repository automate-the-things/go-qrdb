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
	"os"
	"strings"

	"golang.org/x/sys/unix"
)

const bootIDPath = "/proc/sys/kernel/random/boot_id"

// System is the Kernel this process runs on.
type System struct{}

var _ Kernel = System{}

// BootID reads the kernel's boot ID, which every container on it shares.
func (System) BootID() (string, error) {
	b, err := os.ReadFile(bootIDPath)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(b)), nil
}

// SysTime reports whether CAP_SYS_TIME is in this process's effective set.
func (System) SysTime() (bool, error) {
	// Version 3 capabilities are two 32-bit words; the kernel writes both.
	var data [2]unix.CapUserData
	hdr := unix.CapUserHeader{Version: unix.LINUX_CAPABILITY_VERSION_3}
	if err := unix.Capget(&hdr, &data[0]); err != nil {
		return false, err
	}
	return data[unix.CAP_SYS_TIME/32].Effective&(1<<(unix.CAP_SYS_TIME%32)) != 0, nil
}

// Rate reads the kernel's tick and frequency offset without changing them.
func (System) Rate() (Rate, error) {
	var tx unix.Timex
	if _, err := unix.Adjtimex(&tx); err != nil {
		return Rate{}, err
	}
	return Rate{Tick: int64(tx.Tick), Freq: int64(tx.Freq)}, nil
}

// SetRate sets the kernel's tick and frequency offset.
func (System) SetRate(r Rate) error {
	tx := unix.Timex{Modes: unix.ADJ_TICK | unix.ADJ_FREQUENCY}
	setField(&tx.Tick, r.Tick)
	setField(&tx.Freq, r.Freq)
	_, err := unix.Adjtimex(&tx)
	return err
}

// setField stores v in a Timex field, whose width follows the platform's C
// long.
func setField[T ~int32 | ~int64](dst *T, v int64) { *dst = T(v) }
