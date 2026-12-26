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

package entity

// AlreadyRegisteredError is returned when an entity type is re-registered
// with a different struct type.
type AlreadyRegisteredError struct {
	EntityType string
}

// Error implements the error interface.
func (e *AlreadyRegisteredError) Error() string {
	return "entity: already registered with different type: " + e.EntityType
}

// InvalidRegistrationError is returned when a Registration is missing
// required fields.
type InvalidRegistrationError struct {
	Field  string
	Reason string
}

// Error implements the error interface.
func (e *InvalidRegistrationError) Error() string {
	return "entity: invalid registration: " + e.Field + ": " + e.Reason
}
