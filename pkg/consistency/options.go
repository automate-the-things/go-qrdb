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

package consistency

// ReadOptions contains options for read operations.
type ReadOptions struct {
	// Consistency specifies the consistency level for this read.
	Consistency Level

	// Timeout specifies the maximum time in milliseconds to wait for
	// the read to complete. If zero, a default timeout is used.
	Timeout int64

	// AllowStale explicitly allows stale reads.
	// Only effective when Consistency is Eventual.
	AllowStale bool
}

// DefaultReadOptions returns read options with default values.
func DefaultReadOptions() ReadOptions {
	return ReadOptions{
		Consistency: Linearizable,
		Timeout:     5000,
	}
}

// Validate checks if the read options are valid.
func (opts *ReadOptions) Validate() error {
	if !opts.Consistency.IsValid() {
		return &InvalidLevelError{Level: opts.Consistency}
	}
	if opts.Timeout < 0 {
		return &InvalidTimeoutError{Timeout: opts.Timeout}
	}
	return nil
}
