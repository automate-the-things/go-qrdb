# Multi-Database Architecture

> **Status: REFERENCE** · Last verified: 2026-10-21
> Index of the `databases` feature folder. The folder's five documents are the contract; this page holds no requirements of its own.

<!--
Copyright (c) 2026 Jeremy Hahn
Copyright (c) 2026 Automate The Things, LLC

This file is part of go-qrdb.

go-qrdb is dual-licensed:

1. GNU Affero General Public License v3.0 (AGPL-3.0)
   See LICENSE file or visit https://www.gnu.org/licenses/agpl-3.0.html

2. Commercial License
   Contact licensing@automatethethings.com for commercial licensing options.
-->

A QRDB **database** is a named, isolated data store owned by a tenant. A request
selects its database with the `X-QRDB-Database` header (REST), the
`x-qrdb-database` gRPC/Unix metadata key, the QUIC request frame's `database` field, or
the MCP `database` tool argument. The **tenant** is never client-supplied; it
comes from the authenticated identity.

| Document | Holds |
|----------|-------|
| [architecture.md](architecture.md) | What the code does today ("Current state") and the target design |
| [engineering.md](engineering.md) | Implementation contract: backends, manager lifecycle, barrier wiring |
| [cli.md](cli.md) | The `qrdb database` command group |
| [api.md](api.md) | Operations and permissions on every transport |
| [user.md](user.md) | Task-oriented guide |

## Barrier encryption lifecycle

A database whose barrier is enabled is built by the node's
`database.DatabaseBarrierManager` (`pkg/database/barrier_manager.go`), is
named `database/<tenant>/<database>` in the cluster seal record, and is unsealed
and sealed through the database seal operations. Creating the database
initializes its barrier and leaves it unsealed (a Shamir barrier stays sealed
until its holders initialize custody); a node that opens the database from disk
starts it sealed. Dropping the database removes its key material. The
self-managed and system-managed tenant
barrier modes are described in [multi-tenancy](../multi-tenancy/architecture.md#per-tenant-barriers).

## Cross-References

- [Architecture Overview](../01-architecture.md)
- [Configuration Reference](../12-configuration.md)
- [API Reference](../api-server/api.md)
- [Tenant & Database Scoping](../multi-tenancy/architecture.md#scoping)
- [Multi-Tenancy: Isolation, Quotas & Entitlements](../multi-tenancy/architecture.md)
