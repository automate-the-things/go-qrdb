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

package sealhook

import "context"

// RecordMAC authenticates data under one sealed key's root key, as
// (*seal.StorageBarrier).RecordMAC does.
type RecordMAC func(data []byte) ([]byte, error)

// BootstrapRecordKeeper owns the format of a tenant's bootstrap record.
// pkg/tenant implements it. pkg/seal calls it with the tenant's barrier open
// inside but not yet serving, stores what it returns beside the sealed root
// key, and seals the barrier again when Check refuses.
type BootstrapRecordKeeper interface {
	// New returns the record of tenantID's sealed key whose digest is digest,
	// authenticated with mac. prev is the record it replaces, nil for the
	// first, and prevMAC authenticates prev: New refuses a prev that is not
	// authentic, so a re-wrap never signs a tampered record's contents again.
	New(ctx context.Context, tenantID string, prev []byte, prevMAC RecordMAC, digest []byte, mac RecordMAC) ([]byte, error)

	// Check returns nil only when record is authentic under mac and names
	// digest.
	Check(tenantID string, record, digest []byte, mac RecordMAC) error
}

var (
	// KeepBootstrapRecords sets the keeper of every tenant barrier a
	// *seal.BarrierRegistry holds now or later.
	KeepBootstrapRecords func(registry any, keeper BootstrapRecordKeeper)

	// ForgetBootstrapRecord deletes the bootstrap record stored beside the
	// sealed root key at rootKeyPath in a seal.StorageBackend.
	ForgetBootstrapRecord func(ctx context.Context, backend any, rootKeyPath string) error
)
