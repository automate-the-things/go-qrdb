# Async replica: engineering

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.
> This is a Go library only: no server offers it.

Behaviour is in [README.md](README.md), tasks are in [user.md](user.md) and the
exported surface of `pkg/replica` is in [api.md](api.md). This page explains
the design.

## The etcd source does not use the client's `Watch`

`EtcdSource` speaks the etcd watch RPC directly rather than through the
client's `Watch`, which resumes a broken stream after the last event it
delivered and can skip the rest of a split revision. A broken stream ends
instead, and the shipper reopens it from its position.

## The position can trail the applied revision

A `HubSource` response does not show whether its revision is complete. The
shipper applies each event as it arrives, but when revision `R` starts it saves
`R-1`, the last revision known to be complete. A progress watermark is saved as
it is. After a restart the shipper re-applies the first revision that may be
incomplete, which writes the same values again.

## A promote and a batch exclude each other

Each batch is applied under the fence's lock and `Promote` takes the same lock,
so a promote never lands inside a batch. `Promote` saves the position first and
the epoch second. The epoch is stored before it takes effect. Any stored epoch
above 0 marks the store as promoted, and no shipper writes to it again.
