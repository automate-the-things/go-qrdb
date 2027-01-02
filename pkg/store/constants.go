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

package store

import (
	"github.com/jeremyhahn/go-qrdb/pkg/compaction"
	"github.com/jeremyhahn/go-qrdb/pkg/importstage"
	"github.com/jeremyhahn/go-qrdb/pkg/index"
	"github.com/jeremyhahn/go-qrdb/pkg/lease"
	"github.com/jeremyhahn/go-qrdb/pkg/service"
	"github.com/jeremyhahn/go-qrdb/pkg/timeseries"
	"github.com/jeremyhahn/go-qrdb/pkg/vlog"
)

// metaKeyLastApplied is the reserved key used to persist the last applied
// Raft log index for crash recovery. Uses a null prefix to sort before user data.
const metaKeyLastApplied = "\x00__quicraft_last_applied__"

// isNodeLocalKey reports whether k is a record local to this node -- the
// last-applied index -- which a snapshot must not carry and a replica hash
// must not cover, because every replica holds its own value for it.
//
// Both state machines reserve the 0x00 prefix for their own records. All but
// six of those are node-local. The six replicated ones are written only
// in the apply batch, so they travel in snapshots (and so in backups) and are
// covered by the hash like any other applied record:
//
//   - the lease table (lease.TablePrefix): a snapshot that dropped it would
//     hand the recovering replica keys bound to leases it has never heard
//     of, which then never expire;
//   - the compaction table (compaction.TablePrefix): a snapshot that dropped
//     it would leave the recovering replica -- or a restored cluster -- with
//     no compaction policy, and a new leader with no samples, so its
//     schedule would silently stop or restart its retention clock;
//   - the replicated audit table (vlog.TablePrefix): a snapshot that dropped
//     it would hand the recovering replica a chain that resumes from a head
//     no committed log entry produced, breaking the property
//     (docs/audit/architecture.md#the-hash-chain-stays-linear-under-raft-because-it-is-assigned-at-apply-time)
//     this table exists to guarantee;
//   - the import staging table (importstage.TablePrefix): a snapshot that
//     dropped it would hand the recovering replica lease bindings for staged
//     chunks it does not hold, so a chunked import resumed against it after a
//     leader change would find the chunks staged before the snapshot missing;
//   - the secondary-index catalog (index.CatalogPrefix): a snapshot that
//     dropped it would hand the recovering replica index entries with no
//     index definition, so every lookup on an index created before the
//     snapshot would answer "index not found". Because the catalog is in
//     the hash, a create writes its record only when it was proposed under
//     the index-catalog cluster feature (featuregate.IndexCatalog,
//     protocol.IndexCreateOptions.Catalog): a member that predates the
//     catalog writes none, and a group whose members disagreed would
//     diverge. An index created before the feature was active has no
//     record and is not restored on a fresh engine until it is created
//     again;
//   - the time-series layout record (timeseries.KeyLayoutRecord): a snapshot
//     that dropped it would hand the recovering replica points in the compound
//     keys and no record of them, so it would read, and apply commands
//     without the marker, in the previous release's keys.
func isNodeLocalKey(k []byte) bool {
	return len(k) > 0 && k[0] == '\x00' &&
		!lease.IsTableKey(k) && !compaction.IsTableKey(k) && !vlog.IsTableKey(k) && !importstage.IsTableKey(k) &&
		!index.IsCatalogKey(k) && !timeseries.IsLayoutRecord(k)
}

// The internal key namespace is declared once, in pkg/service. This package
// delegates both halves of the guard to it — the predicate and the skip rule —
// so a prefix added there is honoured here automatically and the two can never
// be answered from different lists.

// isInternalKey reports whether k belongs to an internal subsystem's reserved
// namespace and must therefore be excluded from a user-facing key listing.
func isInternalKey(k string) bool {
	return service.IsInternalKey(k)
}

// skipInternalKeyFilter reports whether an enumeration rooted at prefix is the
// owning subsystem reading its own reserved namespace back, in which case the
// filter must not be applied or the subsystem would be hidden from its own
// records.
func skipInternalKeyFilter(prefix string) bool {
	return service.SkipInternalKeyFilter(prefix)
}
