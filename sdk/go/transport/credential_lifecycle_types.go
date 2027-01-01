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

package transport

import "time"

// CredentialSoftDeleteRequest names the credential to soft-delete. A
// soft-deleted credential keeps every version; reads of it are refused until
// it is undeleted or stored again.
type CredentialSoftDeleteRequest struct {
	Name string `json:"name" yaml:"name"`
}

// CredentialUndeleteRequest names the soft-deleted credential to restore.
type CredentialUndeleteRequest struct {
	Name string `json:"name" yaml:"name"`
}

// CredentialDestroyVersionsRequest names the versions whose data is wiped.
// Their numbers stay as tombstones. An empty Versions destroys every
// retained version.
type CredentialDestroyVersionsRequest struct {
	Name     string   `json:"name" yaml:"name"`
	Versions []uint64 `json:"versions,omitempty" yaml:"versions,omitempty"`
}

// CredentialSetMetadataRequest replaces a credential's metadata. An empty
// Metadata clears it.
type CredentialSetMetadataRequest struct {
	Name     string            `json:"name" yaml:"name"`
	Metadata map[string]string `json:"metadata" yaml:"metadata"`
}

// CredentialDescribeRequest names the credential to describe.
type CredentialDescribeRequest struct {
	Name string `json:"name" yaml:"name"`
}

// CredentialDescribeResponse is a credential's state without its value.
type CredentialDescribeResponse struct {
	// Name is the credential's name.
	Name string `json:"name" yaml:"name"`
	// CurrentVersion is the version a plain read returns.
	CurrentVersion uint64 `json:"current_version" yaml:"current_version"`
	// DeletedAt is when the credential was soft-deleted; nil while live.
	DeletedAt *time.Time `json:"deleted_at,omitempty" yaml:"deleted_at,omitempty"`
	// Destroyed lists the versions whose data was destroyed, ascending.
	Destroyed []uint64 `json:"destroyed,omitempty" yaml:"destroyed,omitempty"`
	// Metadata is the credential's metadata.
	Metadata map[string]string `json:"metadata,omitempty" yaml:"metadata,omitempty"`
}

// CredentialDescribeFromUnixNano builds a CredentialDescribeResponse from the
// wire fields every binary transport carries; deletedAtUnixNano is zero while
// the credential is live.
func CredentialDescribeFromUnixNano(name string, current uint64, deletedAtUnixNano int64, destroyed []uint64, md map[string]string) *CredentialDescribeResponse {
	out := &CredentialDescribeResponse{
		Name:           name,
		CurrentVersion: current,
		Destroyed:      destroyed,
		Metadata:       md,
	}
	if deletedAtUnixNano != 0 {
		t := time.Unix(0, deletedAtUnixNano).UTC()
		out.DeletedAt = &t
	}
	return out
}
