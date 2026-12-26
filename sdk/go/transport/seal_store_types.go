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

// SealStorePutRequest contains parameters for storing a secret.
type SealStorePutRequest struct {
	Name   string `json:"name"`
	Secret []byte `json:"secret"`
}

// SealStoreGetRequest contains parameters for retrieving a secret.
type SealStoreGetRequest struct {
	Name string `json:"name"`
}

// SealStoreGetResponse contains a retrieved secret.
type SealStoreGetResponse struct {
	Name   string `json:"name"`
	Secret []byte `json:"secret"`
}

// SealStoreDeleteRequest contains parameters for deleting a secret.
type SealStoreDeleteRequest struct {
	Name string `json:"name"`
}

// SealStoreListResponse contains a list of stored secret names.
type SealStoreListResponse struct {
	Names []string `json:"names"`
}

// SealStoreResealRequest contains parameters for resealing a secret.
type SealStoreResealRequest struct {
	Name string `json:"name"`
}

// SealStoreStatusResponse contains the seal store status.
type SealStoreStatusResponse struct {
	Available   bool     `json:"available"`
	SealerID    string   `json:"sealer_id,omitempty"`
	SecretCount int      `json:"secret_count"`
	SecretNames []string `json:"secret_names,omitempty"`
}
