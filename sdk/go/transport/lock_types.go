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

// LockInfo describes an acquired distributed lock.
type LockInfo struct {
	Key          string `json:"key"`
	FencingToken int64  `json:"fencing_token"`
	LeaseID      int64  `json:"lease_id"`
	HolderID     string `json:"holder_id"`
	Reentrant    bool   `json:"reentrant"`
	AcquireCount int32  `json:"acquire_count"`
	TTL          int64  `json:"ttl"`
	AcquiredAt   int64  `json:"acquired_at"`
}

// LockAcquireRequest contains parameters for acquiring a distributed lock.
type LockAcquireRequest struct {
	Key       string `json:"key"`
	HolderID  string `json:"holder_id,omitempty"`
	TTL       int64  `json:"ttl"`
	Reentrant bool   `json:"reentrant,omitempty"`
}

// LockReleaseRequest contains parameters for releasing a distributed lock.
type LockReleaseRequest struct {
	Key          string `json:"key"`
	FencingToken int64  `json:"fencing_token"`
}

// LockExtendRequest contains parameters for extending a lock's TTL.
type LockExtendRequest struct {
	Key          string `json:"key"`
	FencingToken int64  `json:"fencing_token"`
}

// LockListResponse contains a list of active distributed locks.
type LockListResponse struct {
	Locks []*LockInfo `json:"locks"`
}
