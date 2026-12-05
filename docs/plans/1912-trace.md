# #1912 trace: can a request rebuild a tenant Host after a close?

Since #1906, `tenantHost.Close` no longer seals the tenant key
(`ownerSealedBarrier.Seal` is a no-op). `TenantHostRegistry.services()`
(pkg/server/tenant_db_registry.go) refuses a lazy rebuild only when the move
hold holds the tenant, an encryption migration runs, the barrier is not
registered (`GetTenant` fails), the barrier `IsSealed`, or the seal pause
gate (`ShardPauser.beginStart`) refuses. Every request path
(`rest_registry`, `store_resolver`, `collection_work_journal`) reaches it
through `TenantHostRegistry.Services`.

## 1. Pool seal: `CloseTenantStoresForPool`

Call chain: `service.SealWholeNode` -> `ShardPauser.PauseShards`
(`setSealed(true)`: `beginStart` refuses every build from here) ->
`BarrierRegistry.SealAll` -> `sealTenantsLocked` (every tenant barrier is
sealed) -> `system.Seal()` -> `OnSealing` -> `VolumeLifecycle.lockAll` ->
`lockOne` -> `closeStores` -> `CloseTenantStoresForPool` -> `Host Close`.

Not reachable today: by the time the pool closer runs, the tenant barrier is
sealed (`IsSealed` refuses) and the pause gate refuses (`seal.ErrSealed`).
`lockAll` is the only caller of `lockOne`. The node unseal re-unseals
system-managed tenants and the pools; the first request then rebuilds the
Host lazily, which is the intended re-open. The fix still fences the close
when the barrier is registered and unsealed at close time (defence in depth
for a caller outside the seal), and does not fence a sealed barrier: there
the seal is the fence and its unseal is the explicit re-open.

## 2. Teardown: `CloseTenantRuntime`

Call chain: `TenantService.DeleteTenant` -> `finishTeardown`: step 4a
`CloseTenantRuntime` (pkg/server/tenant_residue.go) closes the Host; step 4b
`registry.DestroyTenant` removes the barrier later. The deleted-tenant
reconcile (`pkg/tenant/deleted_tenants.go`) closes the runtime the same way
before it releases the barrier.

Reachable: between 4a and 4b (and for good when 4b fails and the delete
waits to be re-issued) the barrier is registered and unsealed, and
`dataRootOf` (`LocalTenantDataRoot`, the volume assignment) still resolves.
A request that resolved its database before the fence and calls
`Services` rebuilds the Host for a tenant being torn down, with its key in
memory. Nothing blocks it.

## 3. Move source: `MoveStoreCloser.CloseTenantStores`

Call chain: move step -> `CloseTenantStores`: `hold` (the move hold) ->
close shards -> `hosts.Close` -> `barriers.CloseVolumeTenant`
(`ReleaseTenant`: the barrier leaves the registry).

On success not reachable: the move hold refuses `Services` until
`OpenTenantStores` releases it, and the barrier is unregistered until
`ReopenVolumeTenant`. Reachable on failure: when `CloseVolumeTenant` fails
after the Host closed, the deferred `release` drops the hold while the barrier
is still registered and unsealed, and a request rebuilds the Host on the
source directory. The reopen (`reopen` -> `hosts.Attach`) is the explicit
re-attach: `closedHost` was recorded, so it attaches again.

## Fix

`TenantHostRegistry.CloseFenced` closes the Host and, when the tenant barrier
is registered and unsealed, fences the tenant: `services()` refuses with
`ErrTenantFenced` even though the barrier is unsealed. `Attach` (the move
reopen, the explicit build) lifts the fence. A fenced tenant whose barrier
`services()` finds sealed or unregistered has the stronger fence; the fence
is dropped then, so a later unseal or registration re-opens as before. The
three paths above call `CloseFenced`; `Close` stays unfenced for the
seal enforcer, the pause resume and the encryption migration, which seal or
guard the barrier themselves and rely on the lazy rebuild afterwards.

## Move abort after a failed source close (#1921 review)

A move-source close (`CloseTenantStores`) that fails after the Host closed,
the Host close or the barrier close after it, leaves the barrier registered.
The uncopied abort (`MoveStepRunner.abortUncopied`) then finds the tenant
open in the barrier registry and skips its reopen, so nothing called `Attach`
and the fence lasted until a restart. The failed close now undoes itself
before it releases the move hold: `reattachMoveSourceHost` re-attaches the
Host (which lifts the fence), and if that `Attach` fails it lifts the fence
with `TenantHostRegistry.Unfence` so the next request rebuilds the Host. No
barrier is registered again. A close that succeeds hands the tenant over and
keeps it fenced on the source until the move's reopen.

## Fence keyed to the barrier instance (#1921 review round 2)

The fence was keyed by tenant id alone and dropped only when a later
`services()` saw the barrier sealed or unregistered. A teardown fences while
the barrier is unsealed, then `DestroyTenant` releases it; a tenant
re-created under the same id registers a new barrier before any request
sees the gap, and the stale fence refused it with `ErrTenantFenced` until a
restart. The fence now records the barrier instance it was set on
(`fenced[tenantID] = tb`): `services()` refuses only when `GetTenant` returns
that same instance and drops the entry when it finds another one, and every
`CloseFenced` prunes the fences whose barrier is released, sealed or
replaced. Tests: `TestTenantHostFence_ReCreatedTenantNotFenced` (fence,
`DestroyTenant`, re-register the same id, `Services` builds the Host) and
`TestTenantHostFence_DestroyedFencePruned`, on the real
`TenantHostRegistry` and `BarrierRegistry`.
