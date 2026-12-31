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

package role

import (
	"maps"
	"strconv"
	"unicode/utf8"

	"github.com/jeremyhahn/go-qrdb/pkg/tenant"
)

// maxDisplayNameBytes bounds Role.DisplayName. The other descriptive fields
// take the bounds of a tenant's description and metadata (tenant.Max...).
// Sizes are in bytes of UTF-8.
const maxDisplayNameBytes = 256

// validateFields checks a role's descriptive fields against their bounds. A
// nil field is one the request does not name, and is not checked. A refusal
// names the field and the bound, never the value.
func validateFields(attributes map[string]string, displayName, description *string, metadata map[string]string) error {
	if displayName != nil {
		if err := checkFieldText("display name", *displayName, maxDisplayNameBytes); err != nil {
			return err
		}
	}
	if description != nil {
		if err := checkFieldText("description", *description, tenant.MaxDescriptionBytes); err != nil {
			return err
		}
	}
	// An attribute key has no form, as a user's attribute keys have none.
	if err := checkFieldMap("attributes", attributes, nil); err != nil {
		return err
	}
	return checkFieldMap("metadata", metadata, isMetadataKey)
}

// checkFieldMap refuses m when it has too many entries, or a key or a value
// outside the bounds. wellFormed, when set, is the grammar its keys follow.
func checkFieldMap(field string, m map[string]string, wellFormed func(string) bool) error {
	if len(m) > tenant.MaxMetadataEntries {
		return &ValidationError{Field: field, Reason: "more than " + strconv.Itoa(tenant.MaxMetadataEntries) + " entries"}
	}
	for k, v := range m {
		if k == "" {
			return &ValidationError{Field: field + " key", Reason: "must not be empty"}
		}
		if err := checkFieldText(field+" key", k, tenant.MaxMetadataKeyBytes); err != nil {
			return err
		}
		if wellFormed != nil && !wellFormed(k) {
			return &ValidationError{
				Field:  field + " key",
				Reason: "must contain only [a-z0-9._-] and begin and end with [a-z0-9]",
			}
		}
		if err := checkFieldText(field+" value", v, tenant.MaxMetadataValueBytes); err != nil {
			return err
		}
	}
	return nil
}

// checkFieldText refuses s when it is longer than limit bytes or not valid
// UTF-8. The record is JSON, which would replace an invalid byte silently.
func checkFieldText(field, s string, limit int) error {
	if len(s) > limit {
		return &ValidationError{Field: field, Reason: "exceeds " + strconv.Itoa(limit) + " bytes"}
	}
	if !utf8.ValidString(s) {
		return &ValidationError{Field: field, Reason: "not valid UTF-8"}
	}
	return nil
}

// isMetadataKey reports whether k, which is not empty, follows the grammar
// of a tenant's metadata key: [a-z0-9._-], beginning and ending with
// [a-z0-9].
func isMetadataKey(k string) bool {
	for i := range len(k) {
		c := k[i]
		alnum := c >= 'a' && c <= 'z' || c >= '0' && c <= '9'
		inner := i > 0 && i < len(k)-1 && (c == '.' || c == '_' || c == '-')
		if !alnum && !inner {
			return false
		}
	}
	return true
}

// fieldMap returns the stored form of a map field: a copy, so the caller's
// request never aliases the record, and nil when empty, so a cleared map and
// one never set read the same.
func fieldMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	return maps.Clone(m)
}

// namesFields reports whether the create sets any descriptive field.
func (req *CreateRoleRequest) namesFields() bool {
	return len(req.Attributes) > 0 || req.DisplayName != "" || req.Description != "" || len(req.Metadata) > 0
}

// namesFields reports whether the update names any descriptive field,
// clearing one included.
func (req *UpdateRoleRequest) namesFields() bool {
	return req.Attributes != nil || req.DisplayName != nil || req.Description != nil || req.Metadata != nil
}

// applyFields writes the descriptive fields the update names onto r. A field
// it does not name (nil) keeps its value; a named one is replaced whole, and
// an empty value clears it.
func (req *UpdateRoleRequest) applyFields(r *Role) {
	if req.Attributes != nil {
		r.Attributes = fieldMap(req.Attributes)
	}
	if req.DisplayName != nil {
		r.DisplayName = *req.DisplayName
	}
	if req.Description != nil {
		r.Description = *req.Description
	}
	if req.Metadata != nil {
		r.Metadata = fieldMap(req.Metadata)
	}
}

// auditFieldChanges records in attrs which descriptive fields differ between
// prior and next. Their values stay out of the audit trail.
func auditFieldChanges(attrs map[string]any, prior, next *Role) {
	attrs["attributes_changed"] = !maps.Equal(prior.Attributes, next.Attributes)
	attrs["display_name_changed"] = prior.DisplayName != next.DisplayName
	attrs["description_changed"] = prior.Description != next.Description
	attrs["metadata_changed"] = !maps.Equal(prior.Metadata, next.Metadata)
}
