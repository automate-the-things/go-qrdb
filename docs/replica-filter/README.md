# Replica filter

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## Scope

A tenant names the nodes its Raft groups may use, and go-qrdb places that tenant's replicas only there. It lets a tenant keep its data, its etcd-enabled databases included, on its own nodes, and lets a deployment spread a tenant's groups over chosen operators, sites or hardware. A node outside the filter stores none of the tenant's data or keys and no request of the tenant passes through it in plaintext. Changing the filter moves replicas one member at a time, so the group keeps its quorum.

## Acceptance

A tenant's Raft groups place replicas only on nodes that match the tenant's replica filter; a node outside the filter holds none of the tenant's data or keys and no request of the tenant passes through it in plaintext; a filter change moves replicas one member at a time.
