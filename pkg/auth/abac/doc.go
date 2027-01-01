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

// Package abac provides attribute-based access control (ABAC) as a
// decorator over the qrdb RBAC authorizer.
//
// The package ports the core of go-quicbaas's tested IAM policy engine —
// the YAML policy schema, the policy compiler, the resource trie, the
// condition parser, and the evaluator — into go-qrdb as its canonical
// home. Distribution concerns (policy storage, Raft sync, the PEP cache)
// are intentionally NOT ported; policies are loaded at construction from
// a directory of YAML files or injected directly by embedded hosts.
//
// The active policy set can be replaced at runtime, without restarting the
// embedding process, by calling Decorator.Reload — the seam a downstream
// policy store (e.g. a policy CRUD API) drives after persisting a change.
// Reload compiles and validates the new set before swapping it in, so a
// failed reload leaves the previous set fully in force, and the swap is a
// single atomic pointer store: Authorize always reads a complete policy
// set, lock-free, never a partially applied reload. Construct a Decorator
// that supports Reload even before any policy exists by passing
// WithLiveReload to Decorate.
//
// The Decorator implements auth.Authorizer and composes with the RBAC
// authorizer using hybrid semantics:
//
//  1. An explicit DENY rule match denies immediately — ABAC deny
//     overrides an RBAC allow.
//  2. An explicit ALLOW rule match allows immediately — ABAC can grant
//     beyond RBAC.
//  3. When no policy rule matches, the decision is delegated to the
//     wrapped (inner) authorizer — RBAC decides.
//
// Policies are tenant-scoped by metadata.tenant. For a request targeting
// tenant T, the decorator evaluates T's policies plus the reserved system
// tenant's policies: system-tenant policies act as platform-wide
// guardrails that apply to every tenant, while a tenant's own policies
// never affect any other tenant.
package abac
