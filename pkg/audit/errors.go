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

package audit

// WriteError is returned when writing an audit entry to a backend fails.
type WriteError struct {
	Backend string
	Err     error
}

// Error returns a human-readable description of the write failure.
func (e *WriteError) Error() string {
	return "audit: write to " + e.Backend + " failed: " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *WriteError) Unwrap() error { return e.Err }

// FileError is returned when the audit log file cannot be opened or created.
type FileError struct {
	Path string
	Err  error
}

// Error returns a human-readable description of the file operation failure.
func (e *FileError) Error() string {
	return "audit: cannot open file " + e.Path + ": " + e.Err.Error()
}

// Unwrap returns the underlying error for use with errors.Is and errors.As.
func (e *FileError) Unwrap() error { return e.Err }

// ChainBrokenError is returned by VerifyChain when a hash-chain link is broken
// WITHIN one file. Index is the zero-based position of the first mismatching
// event, counting every line the file holds.
//
// Path names the file. It is optional so the message keeps reading correctly
// when only one file is in question, and is set by every verifier in this
// package because a rotation set holds many.
type ChainBrokenError struct {
	Path     string
	Index    int
	Expected string
	Got      string
}

// Error returns a human-readable description of the chain break.
func (e *ChainBrokenError) Error() string {
	msg := "audit: chain broken at index " + itoa(e.Index)
	if e.Path != "" {
		msg += " of " + e.Path
	}
	return msg + ": expected prevHash " + e.Expected + ", got " + e.Got
}

// LinkReason names the way a rotation set failed to form one chain.
type LinkReason string

const (
	// LinkNoPredecessor means a file declares a seed digest no other file
	// hands off -- the archive before it is missing, or was rewritten.
	LinkNoPredecessor LinkReason = "no file in the set hands off to it"

	// LinkForked means two files claim the same predecessor, or two files end
	// on the same digest. A trail is a line, not a tree.
	LinkForked LinkReason = "two files occupy the same position in the chain"

	// LinkMultipleHeads means more than one file is entered by nothing, so
	// the directory holds more than one trail.
	LinkMultipleHeads LinkReason = "the set holds more than one chain"

	// LinkNoHead means every file is entered by another, which for a finite
	// set means the links form a cycle.
	LinkNoHead LinkReason = "the links form a cycle and the set has no head"
)

// ChainLinkError is returned when every file of a rotation set is internally
// sound but the files do not link into one chain.
//
// DISTINCT FROM ChainBrokenError on purpose: that one says a RECORD was
// changed, this one says a FILE was removed, duplicated or reordered. The
// remediation differs and so does the question an operator asks next.
type ChainLinkError struct {
	// Path is the file the fault was observed at; Other is the file it
	// conflicts with, when the reason names two.
	Path  string
	Other string

	// Digest is the hex digest at which the link failed, when the reason has
	// one.
	Digest string

	// Reason names the failure.
	Reason LinkReason
}

// Error returns a human-readable description of the broken linkage.
func (e *ChainLinkError) Error() string {
	msg := "audit: rotation set does not form one chain at " + e.Path
	if e.Other != "" {
		msg += " (conflicts with " + e.Other + ")"
	}
	msg += ": " + string(e.Reason)
	if e.Digest != "" {
		msg += " (digest " + e.Digest + ")"
	}
	return msg
}

// ConcurrentRotationError is returned when a whole-set verification could not
// observe a stable rotation set because the sink rotated underneath it.
//
// IT IS NOT A TAMPER VERDICT and its message says so. The verification made no
// finding; re-running it is the remedy. Reporting a broken chain from a race
// would be worse than reporting nothing, because an operator who learns the
// signal fires on healthy trails stops reading it.
type ConcurrentRotationError struct {
	Path     string
	Attempts int
}

// Error returns a human-readable description of the unstable read.
func (e *ConcurrentRotationError) Error() string {
	return "audit: could not verify " + e.Path + ": the trail rotated during each of " +
		itoa(e.Attempts) + " attempts, so no consistent view was obtained. " +
		"Nothing is known to be wrong with it; re-run the verification."
}

// FileLockedError is returned when the audit file cannot be opened because
// another process holds an exclusive lock.
type FileLockedError struct {
	Path string
}

// Error returns a human-readable description of the lock conflict.
func (e *FileLockedError) Error() string {
	return "audit: file locked: " + e.Path
}

// VerificationCanceledError is returned when a chain-set verification's
// context was canceled or its deadline exceeded before the walk finished.
//
// IT IS NOT A TAMPER VERDICT, matching ConcurrentRotationError: the walk
// stops as soon as ctx is checked -- per record inside a segment, per segment
// inside a set, and before each retry attempt -- rather than running a
// full-trail scan to completion regardless of the caller giving up on it.
type VerificationCanceledError struct {
	// Path is the file or rotation-set root the walk was checking when it
	// observed cancellation.
	Path string
	Err  error
}

// Error returns a human-readable description of the canceled verification.
func (e *VerificationCanceledError) Error() string {
	return "audit: verification of " + e.Path + " canceled: " + e.Err.Error()
}

// Unwrap returns the underlying context error (context.Canceled or
// context.DeadlineExceeded), so errors.Is against those sentinels works
// through this type.
func (e *VerificationCanceledError) Unwrap() error { return e.Err }

// VerificationBusyError is returned when a chain-set verification is
// requested while one is already running against the same logger.
//
// Concurrent callers do not each start their own full-trail scan: the first
// one runs, and every other caller is refused immediately rather than
// piling up concurrent scans of a trail that can only grow. Retrying later,
// once the in-flight verification has finished, is the remedy.
type VerificationBusyError struct{}

// Error returns a human-readable description of the busy state.
func (e *VerificationBusyError) Error() string {
	return "audit: a chain verification is already in progress"
}

// RetentionError is returned when the retention pruning scan fails.
type RetentionError struct {
	Err error
}

// Error returns a human-readable description of the retention failure.
func (e *RetentionError) Error() string { return "audit: retention failure: " + e.Err.Error() }

// Unwrap returns the underlying error.
func (e *RetentionError) Unwrap() error { return e.Err }

// itoa converts an int to its decimal string representation without
// importing strconv to keep the errors package lightweight.
func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [20]byte
	pos := len(buf)
	for n > 0 {
		pos--
		buf[pos] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return string(buf[pos:])
}
