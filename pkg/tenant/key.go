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

package tenant

// PrefixKey prepends the tenant ID to a key: "tenantID/key".
// For the default tenant, keys are still prefixed for consistency.
func PrefixKey(tenantID, key string) string {
	return tenantID + "/" + key
}

// PrefixKeyBytes prepends the tenant ID to a byte key.
func PrefixKeyBytes(tenantID string, key []byte) []byte {
	prefix := []byte(tenantID + "/")
	result := make([]byte, len(prefix)+len(key))
	copy(result, prefix)
	copy(result[len(prefix):], key)
	return result
}

// StripPrefix removes the tenant prefix from a key.
// Returns the original key if no tenant prefix is found.
func StripPrefix(tenantID, key string) string {
	prefix := tenantID + "/"
	if len(key) > len(prefix) && key[:len(prefix)] == prefix {
		return key[len(prefix):]
	}
	return key
}

// StripPrefixBytes removes the tenant prefix from a byte key.
// Returns the original key if no tenant prefix is found.
func StripPrefixBytes(tenantID string, key []byte) []byte {
	prefix := []byte(tenantID + "/")
	if len(key) > len(prefix) {
		match := true
		for i := range prefix {
			// #nosec G602 -- len(key) > len(prefix) is checked above, and i ranges over prefix.
			if key[i] != prefix[i] {
				match = false
				break
			}
		}
		if match {
			return key[len(prefix):]
		}
	}
	return key
}

// TenantPrefix returns the prefix string for a tenant.
func TenantPrefix(tenantID string) string {
	return tenantID + "/"
}
