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

//go:build clusterproof

package clockrate

import "errors"

var (
	// ErrNoSysTime reports a process without CAP_SYS_TIME in its effective
	// set: adjtimex(2) would refuse to change the rate.
	ErrNoSysTime = errors.New("clockrate: CAP_SYS_TIME is not in the effective set")
	// ErrHarnessKernel reports a target that runs on the harness's own
	// kernel: changing its rate would change the harness's clocks too.
	ErrHarnessKernel = errors.New("clockrate: the target runs on the harness's kernel")
	// ErrUsage reports a malformed clock-rate request.
	ErrUsage = errors.New("clockrate: usage")
	// ErrUnsupported reports a platform without adjtimex(2).
	ErrUnsupported = errors.New("clockrate: adjtimex is Linux-only")
)

// UsageError reports a malformed clock-rate request. It wraps ErrUsage.
type UsageError struct {
	Reason string
}

func (e *UsageError) Error() string { return "clockrate: " + e.Reason }

func (e *UsageError) Unwrap() error { return ErrUsage }

// KernelError reports a kernel call that failed.
type KernelError struct {
	Op  string
	Err error
}

func (e *KernelError) Error() string { return "clockrate: " + e.Op + ": " + e.Err.Error() }

func (e *KernelError) Unwrap() error { return e.Err }
