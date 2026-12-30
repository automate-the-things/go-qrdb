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

package service

import (
	"strings"

	"github.com/jeremyhahn/go-qrdb/internal/holds"
	"github.com/jeremyhahn/go-qrdb/pkg/credentials"
	"github.com/jeremyhahn/go-qrdb/pkg/database"
)

// hardConfinedPrefixes are "__sys:cluster_ca/" and "__sys:cert_ca/", the
// sub-prefixes of the internal key namespace (see internal_keys.go) under
// which CA key material lives: the cluster CA (Key A) and every tenant's
// login CA (Key B), both as pkg/cakey.SoftwareProvider's split
// "material"/"certificate" records.
//
// Only the "material" record under either prefix is hard-confined
// (hardConfinedMaterialSuffix, below) -- never "certificate": the
// certificate is public data by pkg/cakey's own design
// (SoftwareProvider.Seal's doc comment: "Certificate... remains cached:
// it is public data"), and pkg/cert.DefaultCertProvider.CACertPEMs
// legitimately Scans this exact prefix, through this package's own
// FilterInternalMap (below), to enumerate every tenant's Key B
// certificate for the dynamic client-auth trust pool
// (pkg/clienttrust.Pool.Refresh). Confining "certificate" too
// made that Scan filter its own enumeration's result out, under its own
// guard -- so a cert the trust pool legitimately needed to advertise
// disappeared, withdrawing Key B's TLS trust for every tenant with no
// error at all, caught by go-qrdb#591's own regression test rather than
// a targeted one, since it broke as a side effect of a lower-level fix.
//
// They are their own variable, separate from InternalKeyPrefixSystem's
// general "__sys:" discovery guard, for two reasons, not one:
//
//  1. The "ownerEnumerates" escape InternalKeyPrefixSystem is granted
//     (SkipInternalKeyFilter) lets a caller that names "__sys:" outright
//     see every system record unfiltered, because that escape exists for
//     a subsystem reading its OWN bookkeeping back (roles, users, the
//     table catalog). Neither CA's private key material is bookkeeping,
//     and must never ride through that escape just because it happens to
//     live under the same top-level prefix -- FilterInternalKeys and
//     FilterInternalMap strip it unconditionally, even on that branch
//     (see their own doc comments) -- while the certificate half, being
//     public, is left for that escape to handle normally.
//  2. Every (tenant, db) pair resolved through pkg/server's
//     restServiceRegistry is composite-namespaced -- tenant.ComposeNamespace
//     prepends "{tenant}/{db}/" to every key, UNCONDITIONALLY, including
//     for the system tenant's own default database -- so a literal
//     "__sys:cluster_ca/..." or "__sys:cert_ca/..." key named through
//     THAT surface cannot physically collide with the real record. The
//     embedded SDK transport's services
//     (sdk/go/standalone/server.go) are NOT behind that registry,
//     though: they are constructed directly over the node's default shard
//     with no namespace prefix at all, the same shape pkg/cakey's own
//     direct access has, and a data directory that ever established
//     either CA carries its real record on that same shard. A caller
//     reaching the embedded transport's KV/MVCC/Watch/Transaction
//     services directly -- which includes the desktop webview's bindings
//     (cmd/qrdb/bindings_kv.go) -- CAN address the real key by exact
//     name. hardConfinedKV/hardConfinedMVCC/hardConfinedWatch/
//     hardConfinedTransaction below are wrapped around exactly those
//     embedded services (never around pkg/cakey's own n.KV/n.Transaction
//     fields, which are not reached through this package's constructors
//     at all) to close that path: see
//     sdk/go/standalone/server.go's construction of kvSvc,
//     mvccSvc, watchSvc and txSvc.
//
// Key B was not confined here until go-qrdb#591's security review: it
// rode the same storage path and the owner's CA-at-rest ruling already
// requires its at-rest protection to match Key A's, but nothing had
// extended this embedded-transport guard to its prefix, so an embedded
// caller could read a tenant's login CA private key directly by name.
var hardConfinedPrefixes = append(append([]string(nil), hardConfinedMaterialPrefixes...), hardConfinedWholePrefixes...)

// hardConfinedMaterialPrefixes are the CA prefixes of hardConfinedPrefixes,
// under which only the "material" record is confined (see the doc comment
// above).
var hardConfinedMaterialPrefixes = []string{
	InternalKeyPrefixSystem + "cluster_ca/",
	InternalKeyPrefixSystem + "cert_ca/",
}

// hardConfinedWholePrefixes are the prefixes of hardConfinedPrefixes under
// which EVERY record is confined, not only a "material" one.
// "__sys:credentials/" is the credential service's replicated store
// (pkg/credentials, docs/credentials/architecture.md, "Storage"): each
// record under it is a credential's current value, and is reached only through the credential verbs, which
// authorize and audit every access. A point Get through the embedded KV
// would read a value without credentials:retrieve and a Put would replace
// one with no credential authorization or audit, so the whole prefix is
// refused. The credential service's own store (pkg/server/lifecycle's
// kvSealBackend) reaches it through the node's own KV service, never through
// the embedded decorators, and its self-scan rooted at this prefix stays
// unfiltered (isHardConfinedKeyForScan).
// credentials.MigrationClaimPrefix holds the migration claims: each names
// the copy a credential's migration settled on and whether its import is
// complete, so a Put through the embedded KV would redirect or replay a
// migration.
// credentials.MigrationImportPrefix holds the migration import records: each
// tells a retried conflict import that its copy is already committed, so one
// deleted through the embedded KV would let the retry import a stale value
// over a newer credential.
// credentials.MetaKeyPrefix, VersionKeyPrefix and StagedKeyPrefix hold a
// credential's metadata, its retained versions and its staged rotation
// values: former and future secret values, and the record that says which
// version is current and when it rotates.
// "__sys:cert_delegation_policy/" duplicates pkg/cert's unexported
// prefixDelegationPolicy, for the same reason hardConfinedMaterialSuffix
// duplicates cakey's record name (go-qrdb#1187): a standing delegation
// policy authorizes certificate issuance, so an embedded caller holding
// only kv:put must not be able to write one around
// CertEnrollmentService's own policy-admin check. pkg/cert's own narrow
// self-scan of one tenant's policies (ListDelegationPolicies) stays
// visible through FilterInternalMap's owner escape, exactly as
// CACertPEMs' certificate scan does (isHardConfinedKeyForScan).
// credentials.LayoutMovedPrefix holds the store-move markers: a marker
// tells a later move pass the destination copy of a credential is
// committed, so the pass deletes the source records without copying
// them, and a marker forged through the embedded KV would destroy the
// only copy; it also holds the move's conflict records, and one deleted
// through the embedded KV would let a stale source copy bring a deleted
// credential back. credentials.LayoutSourcePrefix holds a source store's
// identity, which the marker keys name: a forged or replaced identity
// would let a move pass claim another source's markers.
// credentials.KeyringKeyPrefix holds the credential store's wrapped data
// key and, without a configured key wrapper, the software key-encryption
// key: a read through the embedded KV would hand out key material, and a
// replaced or deleted record would leave every sealed credential in the
// store unreadable. credentials.ServicePrincipalKeyPrefix holds the secrets of
// service principals' client credentials, which a login compares.
//
// The two first-boot handoff records are confined the same way, as exact
// keys (no other "system/" key is): the pending system SO record
// authorizes an SO enrolment (account, certificate, trust pool, PIN) and
// the pending admin certificate record a bootstrap admin binding, so an
// embedded caller holding only kv:put must not forge, read, replace or
// delete either around roles:assign. First boot reads and writes them
// through the node's raw store, never the wrapped one.
//
// database.CatalogKeyPrefix holds the database catalog: one record per
// database, which every node follows as it applies a change to it
// (pkg/server/lifecycle's catalog watch), opening the database it names,
// moving or disabling its etcd listener, or releasing it and removing its
// directory when the record is deleted. A record forged, replaced or deleted
// through the embedded KV would open, reconfigure or remove a database with
// no databases:* authorization, so the whole prefix is refused.
// database.KVCatalog writes it through the node's own store, never through
// the embedded decorators, and its own scans are rooted at this prefix.
//
// The records the catalog keeps beside a database's record follow the same
// rule: its extension, its revision, its name's generation counter, the
// claim on its root directory, and the mark that a tenant's claims are
// indexed. KVCatalog writes them in the batch that writes the record.
//
// holds.KeyPrefix holds the hold records: a target is out of service while
// one stands, and only its source lifts it. One deleted through the embedded
// KV would lift another source's hold, and one forged would take a target out
// of service, so the whole prefix is refused. holds.Store reaches it through
// the node's own store, never through the embedded decorators.
//
// hardConfinedTenantRoots hold the service principals: the records, the claim
// on each name and the claim on each certificate. A login trusts what they
// say, so one written through the embedded KV would bind a credential with no
// service_principals:bind_credential and no audit event.
// serviceprincipal.Store reaches them through the node's own store.
var hardConfinedWholePrefixes = append([]string{
	InternalKeyPrefixSystem + "credentials/",
	credentials.MigrationClaimPrefix,
	credentials.MigrationImportPrefix,
	credentials.MetaKeyPrefix,
	credentials.VersionKeyPrefix,
	credentials.StagedKeyPrefix,
	credentials.LayoutMovedPrefix,
	credentials.LayoutSourcePrefix,
	credentials.KeyringKeyPrefix,
	credentials.ServicePrincipalKeyPrefix,
	delegationPolicyConfinedPrefix,
	pendingSystemSOConfinedKey,
	pendingAdminCertConfinedKey,
	database.CatalogKeyPrefix,
	catalogExtensionConfinedPrefix,
	catalogGenerationConfinedPrefix,
	catalogRevisionConfinedPrefix,
	database.RootClaimKeyPrefix,
	database.RootClaimIndexedPrefix,
	holds.KeyPrefix,
}, hardConfinedTenantRoots...)

// hardConfinedTenantRoots are the whole-confined prefixes that are confined in
// a tenant's own namespace too, as "<tenant>/" + root: a node with one shared
// store keeps each tenant's service principals there under
// tenant.IdentityNamespace, the system tenant's included, so the embedded
// services, which carry no namespace, name them by that longer key.
var hardConfinedTenantRoots = []string{
	servicePrincipalConfinedPrefix,
	servicePrincipalIndexConfinedPrefix,
}

// These duplicate pkg/serviceprincipal's unexported key prefixes: the records,
// and the indexes that claim a name or a certificate.
// TestHardConfined_CoversEveryRecordAServicePrincipalWrites fails if they
// drift.
const (
	servicePrincipalConfinedPrefix      = "__sys:service_principals/"
	servicePrincipalIndexConfinedPrefix = "__sys:service_principal_idx/"
)

// These duplicate pkg/database's unexported catalogExtensionPrefix,
// catalogGenerationPrefix and catalogRevisionPrefix;
// TestHardConfined_CoversEveryRecordTheCatalogWrites fails if they drift.
const (
	catalogExtensionConfinedPrefix  = "__sys:dbrecord/"
	catalogGenerationConfinedPrefix = "__sys:dbgeneration/"
	catalogRevisionConfinedPrefix   = "__sys:dbrevision/"
)

// pendingSystemSOConfinedKey is the raw key of the ceremony -> first-boot
// system SO handoff: tenant.IdentityNamespace(tenantid.System) +
// firstboot.PendingSystemSOKey, as sdk/go/node's systemPendingAdminCertStore
// composes it on the node's own shard. It is reproduced, not composed, for
// the same reason as delegationPolicyConfinedPrefix;
// TestPendingAdminCertStore_SystemSORecordIsHardConfined fails if they drift.
const pendingSystemSOConfinedKey = "system/pending-system-so"

// pendingAdminCertConfinedKey is the raw key of the ceremony -> first-boot
// bootstrap admin certificate handoff: tenant.IdentityNamespace(tenantid.System)
// + firstboot.PendingAdminCertKey, composed the same way as
// pendingSystemSOConfinedKey; TestPendingAdminCertStore_SystemSORecordIsHardConfined
// fails if they drift.
const pendingAdminCertConfinedKey = "system/pending-admin-cert"

// delegationPolicyConfinedPrefix duplicates pkg/cert's unexported
// prefixDelegationPolicy; TestDelegationPolicy_RecordsSitUnderTheConfinedPrefix
// fails if the two drift apart.
const delegationPolicyConfinedPrefix = "__sys:cert_delegation_policy/"

// hardConfinedAllPrefixes is every confined namespace, for the root,
// range and overlap tests below that do not look at a key's suffix:
// hardConfinedPrefixes already lists hardConfinedMaterialPrefixes followed
// by hardConfinedWholePrefixes.
var hardConfinedAllPrefixes = hardConfinedPrefixes

// hardConfinedMaterialSuffix is cakey.SoftwareProvider's literal record
// name for the private half of any CA it manages (keyMaterial in
// pkg/cakey/software.go), reproduced here rather than imported for the
// same reason sdk/go/conformance's own confinement tests name the
// wire-level string directly: a security guard should not depend on a
// constant it could silently drift apart from.
const hardConfinedMaterialSuffix = "/material"

// hardConfinedPrefixEnds are the exclusive upper bounds of every key under
// the matching entry of hardConfinedPrefixes: the smallest string that
// sorts after all of them. Incrementing the entry's last byte is correct
// here because that byte is always below 0xFF ('/' for the prefixes, 'o'
// and 't' for the exact handoff keys) and so can never overflow.
// Used only by hardConfinedRangeOverlaps/hardConfinedOverlapRanges to
// decide whether a RANGE could reach a confined key at all -- a coarser,
// prefix-only test than isHardConfinedKey's, deliberately: narrowing a
// range to the exact material records within it, rather than the whole
// CA prefix, would cost a second overlap test per candidate key for no
// benefit, since every candidate is re-checked by isHardConfinedKey (or
// filterHardConfinedKeys/Map) before it is ever returned to a caller.
var hardConfinedPrefixEnds = func() []string {
	ends := make([]string, len(hardConfinedAllPrefixes))
	for i, p := range hardConfinedAllPrefixes {
		b := []byte(p)
		b[len(b)-1]++
		ends[i] = string(b)
	}
	return ends
}()

// hardConfinedPrefixesLabel names every hard-confined prefix for an error
// message, when the specific offending key is not available to the
// caller (a bulk Transaction/Batch op that only reports "touches the
// confined namespace", not which key within it).
var hardConfinedPrefixesLabel = strings.Join(hardConfinedAllPrefixes, " or ")

// isHardConfinedKey reports whether key is a CA's own "material" record --
// never its "certificate" sibling, which is public (see this file's own
// doc comment above) -- or any key under hardConfinedWholePrefixes.
func isHardConfinedKey(key string) bool {
	return isHardConfinedWholeKey(key) || isHardConfinedMaterialKey(key)
}

// isHardConfinedWholeKey reports whether key lies under one of
// hardConfinedWholePrefixes, whatever its suffix.
func isHardConfinedWholeKey(key string) bool {
	return hardConfinedWholePrefix(key) != ""
}

// hardConfinedWholePrefix returns the entry of hardConfinedWholePrefixes
// key lies under, whether at the store's root or in a tenant's namespace, or
// "" when it lies under none.
func hardConfinedWholePrefix(key string) string {
	for _, p := range hardConfinedWholePrefixes {
		if strings.HasPrefix(key, p) {
			return p
		}
	}
	_, root := splitTenantConfinedKey(key)
	return root
}

// splitTenantConfinedKey returns the "<tenant>/" key begins with and the entry
// of hardConfinedTenantRoots that follows it, or two empty strings when key is
// no such key.
func splitTenantConfinedKey(key string) (namespace, root string) {
	slash := strings.IndexByte(key, '/')
	if slash <= 0 {
		return "", ""
	}
	for _, p := range hardConfinedTenantRoots {
		if strings.HasPrefix(key[slash+1:], p) {
			return key[:slash+1], p
		}
	}
	return "", ""
}

// anyTenantUnder reports whether a tenant's namespace can begin with prefix,
// which holds no '/': any can but one with a control byte or one inside the
// internal namespace, neither of which a tenant ID may have
// (tenant.ValidateTenantID).
func anyTenantUnder(prefix string) bool {
	if strings.HasPrefix(prefix, InternalKeyPrefixSystem) {
		return false
	}
	for i := 0; i < len(prefix); i++ {
		if prefix[i] < ' ' {
			return false
		}
	}
	return true
}

// tenantConfinedPrefixOverlaps is hardConfinedPrefixOverlaps for the roots
// confined in a tenant's namespace. A prefix that does not end the tenant's
// name can reach any tenant whose name continues it.
func tenantConfinedPrefixOverlaps(prefix string) bool {
	slash := strings.IndexByte(prefix, '/')
	if slash < 0 {
		return anyTenantUnder(prefix)
	}
	rest := prefix[slash+1:]
	for _, p := range hardConfinedTenantRoots {
		if slash > 0 && (strings.HasPrefix(p, rest) || strings.HasPrefix(rest, p)) {
			return true
		}
	}
	return false
}

// tenantConfinedOverlapRanges is hardConfinedOverlapRanges for the roots
// confined in a tenant's namespace, over a range with an end. A range within
// one tenant's namespace is cut to that tenant's confined records. A range
// that spans namespaces can hold those of any number of tenants, so it is
// returned whole.
func tenantConfinedOverlapRanges(start, end string) [][2][]byte {
	// Every key of the range begins with prefix.
	prefix := start
	for prefix != "" && !withinPrefix(end, prefix) {
		prefix = prefix[:len(prefix)-1]
	}
	slash := strings.IndexByte(prefix, '/')
	if slash < 0 {
		if !anyTenantUnder(prefix) || (prefix == start && end <= start+" ") {
			return nil
		}
		return [][2][]byte{{[]byte(start), []byte(end)}}
	}
	var out [][2][]byte
	for _, p := range hardConfinedTenantRoots {
		root := prefix[:slash+1] + p
		from, to := max(start, root), min(end, confinedPrefixEnd(root))
		if slash > 0 && from < to {
			out = append(out, [2][]byte{[]byte(from), []byte(to)})
		}
	}
	return out
}

// withinPrefix reports whether every key below end, from one that begins with
// prefix on, begins with prefix too.
func withinPrefix(end, prefix string) bool {
	bound := confinedPrefixEnd(prefix)
	return bound != "" && end <= bound
}

// confinedPrefixEnd returns the smallest string that sorts after every key
// under prefix, or "" when there is none.
func confinedPrefixEnd(prefix string) string {
	b := []byte(prefix)
	for len(b) > 0 {
		if b[len(b)-1] != 0xFF {
			b[len(b)-1]++
			return string(b)
		}
		b = b[:len(b)-1]
	}
	return ""
}

// isHardConfinedMaterialKey reports whether key is a CA's own "material"
// record under one of hardConfinedPrefixes.
func isHardConfinedMaterialKey(key string) bool {
	if !strings.HasSuffix(key, hardConfinedMaterialSuffix) {
		return false
	}
	for _, p := range hardConfinedMaterialPrefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

// isHardConfinedRoot reports whether prefix is exactly one of
// hardConfinedPrefixes -- a confined CA's own bare root, named outright
// as a prefix/enumeration-root argument rather than a specific key. The
// embedded-transport decorators' point-key-shaped refusal checks
// (hardConfinedKV.List/Scan and friends, hardConfinedWatch's entity-type
// watch) use this ALONGSIDE isHardConfinedKey: naming the confined root
// directly as "the thing to enumerate" is the same kind of overt probe
// naming the material key directly is, refused outright rather than
// merely filtered, even though the bare root is not itself a record with
// a secret value. It is deliberately NOT part of isHardConfinedKey or
// isHardConfinedKeyForScan: neither pkg/cert.DefaultCertProvider.CACertPEMs'
// own self-scan (which queries exactly this root) nor the certificate
// visibility isHardConfinedKeyForScan grants it should be refused outright
// for asking the question isHardConfinedRoot answers about a DIFFERENT
// kind of caller.
func isHardConfinedRoot(prefix string) bool {
	for _, p := range hardConfinedAllPrefixes {
		if prefix == p {
			return true
		}
	}
	namespace, root := splitTenantConfinedKey(prefix)
	return root != "" && prefix == namespace+root
}

// hardConfinedRangeOverlaps reports whether the half-open byte range
// [start, end) could contain a hard-confined key. An empty end is treated
// as a single-key probe at start, matching this codebase's own convention
// for a Range/Op whose end is nil or empty: "only the key at start", not
// "unbounded above" (see MVCCKVServicer.Range and lock.Op.RangeEnd).
//
// A range that begins outside the records confined in a tenant's namespace and
// may reach them is not reported here: whether one is there is the store's to
// say (tenantConfinedOverlapRanges).
func hardConfinedRangeOverlaps(start, end string) bool {
	if end == "" {
		return isHardConfinedKey(start)
	}
	for i, p := range hardConfinedAllPrefixes {
		if start < hardConfinedPrefixEnds[i] && end > p {
			return true
		}
	}
	return start < end && isHardConfinedWholeKey(start)
}

// hardConfinedPrefixOverlaps reports whether an enumeration or watch
// rooted at prefix could reach a hard-confined key: either prefix lies
// inside a confined namespace (an ordinary isHardConfinedKey match) or a
// confined namespace lies inside prefix (a broader sweep -- "__sys:", "",
// or any other ancestor prefix -- that would reach it too).
func hardConfinedPrefixOverlaps(prefix string) bool {
	return rootConfinedPrefixOverlaps(prefix) || tenantConfinedPrefixOverlaps(prefix)
}

// rootConfinedPrefixOverlaps is hardConfinedPrefixOverlaps for the namespaces
// confined at the root of a store.
func rootConfinedPrefixOverlaps(prefix string) bool {
	for _, p := range hardConfinedAllPrefixes {
		if strings.HasPrefix(p, prefix) || strings.HasPrefix(prefix, p) {
			return true
		}
	}
	return false
}

// hardConfinedOverlapRanges returns the intersection of [start, end) with
// every hard-confined prefix's own [prefix, prefixEnd) that it overlaps --
// usually zero or one entry, two only when the caller's own range spans
// more than one confined prefix (an unprefixed "__sys:" sweep spans both).
// A range that spans tenants' namespaces is its own single entry, since each
// of them can hold a confined record (tenantConfinedOverlapRanges).
// Each returned sub-range is a clamp a caller has already established
// overlaps (hardConfinedRangeOverlaps) and needs scoped to exactly its own
// confined portion, e.g. for a dedicated count-only sub-query.
func hardConfinedOverlapRanges(start, end []byte) [][2][]byte {
	var out [][2][]byte
	if string(start) < string(end) {
		out = tenantConfinedOverlapRanges(string(start), string(end))
		if len(out) == 1 && string(out[0][0]) == string(start) && string(out[0][1]) == string(end) {
			return out
		}
	}
	for i, p := range hardConfinedAllPrefixes {
		pEnd := hardConfinedPrefixEnds[i]
		overlaps := false
		if len(end) == 0 {
			overlaps = strings.HasPrefix(string(start), p)
		} else {
			overlaps = string(start) < pEnd && string(end) > p
		}
		if !overlaps {
			continue
		}
		clampedStart := start
		if string(start) < p {
			clampedStart = []byte(p)
		}
		clampedEnd := end
		if len(end) == 0 || string(end) > pEnd {
			clampedEnd = []byte(pEnd)
		}
		out = append(out, [2][]byte{clampedStart, clampedEnd})
	}
	return out
}

// isHardConfinedKeyForScan reports whether key must be stripped from an
// enumeration whose own query root was scanPrefix. Every "material"
// record is always stripped (isHardConfinedKey, unconditionally -- a
// scan never has a legitimate reason to see a CA's private key). A
// "certificate" record, like every record under hardConfinedWholePrefixes,
// is stripped TOO, but ONLY when scanPrefix is
// broader than (an ancestor of) the confined CA root key belongs to --
// "__sys:" itself, or any other sweep wider than the CA subsystem's own
// namespace -- never when scanPrefix is at or below that root, which is
// the CA subsystem's own narrow self-scan
// (pkg/cert.DefaultCertProvider.CACertPEMs' tenant-discovery
// enumeration) or an embedded caller naming the CA's root directly,
// whose certificate confinement never protected from a point Get either
// (it is public data; see this file's own doc comment above
// hardConfinedPrefixes). A key under hardConfinedWholePrefixes follows
// the certificate rule: stripped from a broader sweep, left in pkg/cert's
// own narrow self-scan (ListDelegationPolicies), which the embedded
// decorators never reach because they refuse such a scan root outright.
func isHardConfinedKeyForScan(key, scanPrefix string) bool {
	if isHardConfinedMaterialKey(key) {
		return true
	}
	for _, p := range hardConfinedAllPrefixes {
		if !strings.HasPrefix(key, p) {
			continue
		}
		if !strings.HasPrefix(scanPrefix, p) {
			return true
		}
	}
	namespace, root := splitTenantConfinedKey(key)
	return root != "" && !strings.HasPrefix(scanPrefix, namespace+root)
}

// filterHardConfinedKeys returns a new slice with every key
// isHardConfinedKeyForScan refuses for scanPrefix removed, for
// FilterInternalKeys' owner-escape branch (internal_keys.go) and for the
// embedded-transport decorators' List/Scan overrides.
func filterHardConfinedKeys(keys []string, scanPrefix string) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		if !isHardConfinedKeyForScan(k, scanPrefix) {
			out = append(out, k)
		}
	}
	return out
}

// filterHardConfinedMap removes every key isHardConfinedKeyForScan
// refuses for scanPrefix from data in place and returns it, for
// FilterInternalMap's owner-escape branch (internal_keys.go) and for the
// embedded-transport decorators' Scan overrides.
func filterHardConfinedMap(data map[string][]byte, scanPrefix string) map[string][]byte {
	for k := range data {
		if isHardConfinedKeyForScan(k, scanPrefix) {
			delete(data, k)
		}
	}
	return data
}

// HardConfinedKeyError is returned by the embedded-transport decorators
// (hardConfinedKV, hardConfinedMVCC, hardConfinedWatch,
// hardConfinedTransaction) when a caller-named key, prefix, or range
// reaches into the hard-confined namespace through a point-key or
// transaction-compare verb -- one that cannot simply filter the key out
// of a result set the way an enumeration can.
//
// The refusal is unconditional and has no override: unlike
// IsInternalKey's discovery guard, there is no escape for a caller that
// names the prefix outright, because doing so is exactly the attempt this
// guards against. Transports map it to 403 Forbidden / codes.PermissionDenied,
// the same class as RestoreInternalKeyError: it reports an operation the
// caller is not permitted to perform, not a malformed one.
type HardConfinedKeyError struct {
	// Key is the offending key or prefix.
	Key string
}

// Is reports a confinement refusal as ErrNotStored: every decorator returns
// it before the request reaches the inner service, so nothing was proposed
// and a quota wrapper gives back what it reserved for the write.
func (e *HardConfinedKeyError) Is(target error) bool { return target == ErrNotStored }

// Error returns a human-readable description. A key under
// hardConfinedWholePrefixes is reported as its confined namespace only:
// a delegation policy's key names a tenant and a principal, which the
// refusal does not echo back.
func (e *HardConfinedKeyError) Error() string {
	if p := hardConfinedWholePrefix(e.Key); p != "" {
		return "service: " + p + " is not reachable through this surface"
	}
	return "service: " + e.Key + " is not reachable through this surface"
}
