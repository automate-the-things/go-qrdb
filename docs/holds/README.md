# Holds

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-29
> Conflicts with this document are defects. Fix them here first.

## Scope

A **hold** says "this source holds this target, for this reason". A target is held while at least one hold on it stands, and active only while none does. A source is a party with its own ground for holding a target, so two sources can hold one target at once and each lifts only its own hold.

go-qrdb names no kind of target and no source. The embedder registers both, with the rule of who may act as each source. go-qrdb keeps the records, answers whether a target is held, audits each change and raises an event for it. What a held target may not do is decided by the layer that asks.

Holds have no verb on any transport: an embedder reaches them in the process, through `sdk/go` and `sdk/go/node`. A layer that wants to offer them to clients serves its own verbs.

## Acceptance

On three members two sources hold one target, lifting one leaves it held, and a source cannot lift the other's. A hold placed on one member is answered on every member.

Proved by `sdk/go/node/holds_cluster_test.go`:

| Test | What it proves |
|---|---|
| `TestClusteredNode_HoldsAcceptance` | two sources on one target, each call on another member; the target is active only once both have lifted; neither lifts the other's |
| `TestClusteredNode_HoldsAnsweredOnEveryMember` | a hold placed on one member is answered on every member |
| `TestClusteredNode_HoldsAnsweredWithoutQuorum` | a member that lost its quorum still answers that the target is held, and lifts nothing |
| `TestClusteredNode_HoldsEventOnEveryMember` | each member raises one event for a placing and one for a lifting |

## The record

A hold is one record in the system tenant's store, replicated like every other record. Its key is the kind, the target and the source (`HoldID`), so one source holds one target at most once.

| Field of `HoldRecord` | Meaning |
|---|---|
| `Kind`, `Target`, `Source` | which target is held, and by which source |
| `Reason` | one of the codes the source registered |
| `Reference` | text of the source's own, such as a ticket: UTF-8, at most 1024 bytes, never interpreted, may be empty |
| `RequestedBy`, `RequestedByTenant` | the subject and the tenant of the caller who asked for the hold |
| `PlacedAt` | when it was placed, in UTC |

A target is any non-empty UTF-8 text. It may contain a `/`.

## Registering kinds and sources

```go
registry := sdk.NewHoldRegistry()
if err := registry.RegisterKind("invoice"); err != nil {
	return err
}
mayAct := func(_ context.Context, caller *sdk.Identity) error {
	if caller.Subject != "billing-keeper" {
		return errors.New("not the billing keeper")
	}
	return nil
}
if err := registry.RegisterSource("billing", mayAct, "dispute", "overdue"); err != nil {
	return err
}

n, err := node.NewStandaloneNode(ctx, cfg, nil, node.WithHoldRegistry(registry))
```

`WithHoldRegistry` is an option of every node constructor, clustered or standalone, sealed or not.

- A source is registered with its rule (`HoldActRule`) and at least one reason. The rule gets the caller's identity and returns an error to refuse it. go-qrdb has no rule of its own that lets a caller through.
- The name of a kind, a source or a reason is 1 to 64 characters: lower-case letters, digits, `.`, `_` and `-`. It starts with a letter and ends with a letter or a digit.
- A name is registered once. A second registration is refused, and nothing is unregistered.
- A name may be registered while the node runs. The next call knows it.
- **The registry is not replicated.** Register the same names on every member: a member refuses to place or lift a hold for a name it was not given. It still answers for such a hold, and raises its events.
- Without `WithHoldRegistry` the node has an empty registry of its own, which `HoldService().Registry()` returns.

## The service

`(*node.Node).HoldService()` returns the member's `*sdk.HoldService`. It is nil until release admission passes, and while the node is sealed. Migrating the node's encryption gives the node a new service over the same registry and holds; the listeners of the old one end, so ask the node again.

### Place and lift

```go
id := sdk.HoldID{Kind: "invoice", Target: "inv/7", Source: "billing"}
ctx = sdk.WithIdentity(ctx, caller)

placed, err := n.HoldService().Place(ctx, id, "dispute", "ticket 4711")
lifted, err := n.HoldService().Lift(ctx, id)
```

Any member takes both calls; the change goes through the leader. The caller is the identity on the context.

- `Place` returns whether it placed the hold. Where the source's hold already stands it returns `false` and no error, and the standing record keeps its reason, reference, requester and time.
- `Lift` returns whether it lifted the hold. Where none stands it returns `false` and no error.
- There is no call that lifts another source's hold, or every hold on a target.
- After a `*sdk.HoldStoreError` it is not known whether the change was made. Making the same call again is safe.

A call is refused, and changes nothing, with:

| Error | Cause |
|---|---|
| `*sdk.HoldUnregisteredError` | the kind, the source or the reason is not registered on this member |
| `*sdk.HoldNotSourceError` | the source's rule refuses the caller |
| `*sdk.HoldInvalidFieldError` | the target is empty or not UTF-8, the reference is too long or not UTF-8, or `Place` was called by an identity without a subject or a tenant |
| `*audit.GateError` | the call cannot be audited and the node's audit policy is fail-closed |

### Ask

```go
held, sources, err := n.HoldService().IsHeld(ctx, "invoice", "inv/7")
if err != nil || held {
	// not active
}
```

- `IsHeld` answers whether the target is held, and by which sources. **On an error take the target as held.** A stored record that cannot be read gives `*sdk.HoldMalformedRecordError`; its source can still lift it.
- `ByTarget` lists the records on one target, and `BySource` the records one source has placed. `BySource` reads the key of every hold: do not call it on a hot path.

The questions ask nothing about the caller. Whoever hands the service on decides who may ask.

Each answer comes from the member's own copy of the store, with no call to another member. The member caches the answers of `IsHeld` for as long as its watch on the records runs, and drops them when a record changes.

**A member answers what it has applied.** A change can reach another member after the call that made it has returned, so a member that is behind gives the older answer until it has caught up.

### A member without quorum

It goes on answering from its own copy: a target that was held when it lost the quorum is still held. It cannot learn of a change made since on the other side, so a hold placed or lifted there is missing from its answers until it is back in contact.

It places and lifts nothing. `Place` and `Lift` fail with `*sdk.HoldStoreError` when the context ends or the store gives up, whichever is first; under a fail-closed audit policy the audit record may fail before that, with `*audit.GateError`. Give the context a deadline.

### Listen

```go
listener := n.HoldService().Listen()
defer listener.Remove()
for {
	event, err := listener.Next(ctx)
	if err != nil {
		return err
	}
	switch event.Change {
	case sdk.HoldPlaced: // event.Kind, event.Target, event.Source
	case sdk.HoldLifted:
	}
}
```

Every member raises one event for each hold placed or lifted, when it applies the change, whichever member was asked. A call that changed nothing raises none.

- A listener gets the changes applied after `Listen`, in the order they were applied. The holds that already stand raise nothing: read them with `ByTarget` or `BySource`.
- An event carries the hold's ID and not its record.
- **Remove a listener that is no longer read.** Its queue has no limit, so that a slow reader loses nothing and holds up nobody. One that is dropped without `Remove` keeps its place and its queue, and the queue grows with every change until the service stops.
- After `Remove`, `Next` returns `*sdk.HoldListenerEndedError`. When the service stops, `Next` first returns the events still queued.
- When the member fell behind and the changes it missed are no longer in the store's history, it raises the difference between the holds it last knew and those that stand. A hold both placed and lifted in between is then not reported.

## Audit

Each `Place` and `Lift` that passes the registry and the source's rule writes two records: one with the outcome `permitted` before the change, and one with the result after it. Under a fail-closed policy the change is refused when the first cannot be written. See [audit](../audit/).

| Field | Value |
|---|---|
| action | `hold.place` or `hold.lift` |
| resource | `hold` |
| actor | the caller's subject |
| attributes | `kind`, `target`, `source`, `actor_tenant`; for a placing also `reason` and `reference`; in the record of a success also `changed`, which is `false` when the call changed nothing |
