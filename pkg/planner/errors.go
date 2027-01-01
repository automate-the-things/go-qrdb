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

package planner

// FieldNotFoundError is returned when a predicate references a field that
// does not exist on the entity type being evaluated.
type FieldNotFoundError struct {
	// Field is the name of the missing field.
	Field string

	// EntityType is the string representation of the entity's reflect.Type.
	EntityType string
}

// Error implements the error interface.
func (e *FieldNotFoundError) Error() string {
	return "planner: field " + e.Field + " not found on entity type " + e.EntityType
}
