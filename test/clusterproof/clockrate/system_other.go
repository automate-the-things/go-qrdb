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

//go:build clusterproof && !linux

package clockrate

// System is the Kernel this process runs on. Off Linux every call reports
// ErrUnsupported.
type System struct{}

var _ Kernel = System{}

// BootID reports ErrUnsupported.
func (System) BootID() (string, error) { return "", ErrUnsupported }

// SysTime reports ErrUnsupported.
func (System) SysTime() (bool, error) { return false, ErrUnsupported }

// Rate reports ErrUnsupported.
func (System) Rate() (Rate, error) { return Rate{}, ErrUnsupported }

// SetRate reports ErrUnsupported.
func (System) SetRate(Rate) error { return ErrUnsupported }
