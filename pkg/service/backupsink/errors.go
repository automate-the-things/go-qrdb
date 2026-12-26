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

package backupsink

// EncodeError indicates a backup could not be serialized for persistence.
type EncodeError struct {
	ID  string
	Err error
}

func (e *EncodeError) Error() string {
	return "backupsink: encode backup " + e.ID + ": " + e.Err.Error()
}

func (e *EncodeError) Unwrap() error { return e.Err }

// DecodeError indicates a persisted backup could not be deserialized.
type DecodeError struct {
	ID  string
	Err error
}

func (e *DecodeError) Error() string {
	return "backupsink: decode backup " + e.ID + ": " + e.Err.Error()
}

func (e *DecodeError) Unwrap() error { return e.Err }
