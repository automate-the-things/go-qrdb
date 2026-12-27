# Distributed Locks — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

A distributed lock lets one process at a time into a critical section across
machines. Each acquisition comes with a **fencing token** — a number that only
goes up — and using it is what separates a safe lock from a hopeful one. Typical
uses are leader election and mutual exclusion around a shared resource.

## Prerequisites

A reachable server, standalone or raft, client certificates, an unsealed
barrier, and the `locks:*` permissions for the verbs you use. The database must
not be on a dedicated non-raft store.

## What a lock name means

**A lock name is scoped to your tenant and your database.** Two organizations
on the same cluster can both hold `deploy` and neither will wait for the other;
so can your `billing` and `reporting` databases. Names like `migrate`,
`leader` and `cron` are safe to use for exactly this reason — they collide with
your own processes, which is the point, and with nobody else's.

The corollary is the thing to watch for: **two processes that should contend
must name the same database.** If a job runs twice and the lock looked healthy,
check that both runs used the same `--database`.

## First run

```bash
qrdb lock trylock jobs/nightly-report --ttl 300 --output json
```

If you got a result, you hold the lock. Note `fencing_token`. When you are done:

```bash
qrdb lock release jobs/nightly-report --token 4711
```

With no `--transport` or `--server`, the CLI talks to the default Unix socket
(`/var/run/qrdbd/qrdbd.sock`) when it exists, so the commands above work on the
server host.

### First run from another machine

Point the CLI at the server with `--server`. A bare `host:port` selects gRPC
(the gRPC port is `63003`); an `https://` URL selects REST (the admin port is
`63002`). Add your client certificate flags:

```bash
qrdb lock trylock jobs/nightly-report --ttl 300 --output json \
  --server db.example.com:63003 \
  --ca-file ca.pem --cert-file client.pem --key-file client-key.pem
```

The same call over REST with `curl`:

```bash
curl --cacert ca.pem --cert client.pem --key client-key.pem \
  -X POST https://db.example.com:63002/lock/trylock \
  -H 'Content-Type: application/json' \
  -d '{"key":"jobs/nightly-report","holder_id":"worker-7","ttl":300}'
```

`ttl` is in seconds. The answer carries `fencing_token`, `lease_id`,
`holder_id`, `acquire_count` and `acquired_at`. Release with the token you were
given:

```bash
curl --cacert ca.pem --cert client.pem --key client-key.pem \
  -X POST https://db.example.com:63002/lock/release \
  -H 'Content-Type: application/json' \
  -d '{"key":"jobs/nightly-report","fencing_token":4711}'
```

A successful release answers `{"status":"released"}`. To read a lock, use
`GET /lock/status?key=jobs/nightly-report` or `GET /lock/list?prefix=jobs/`.
REST requests name the database with the `X-QRDB-Database` header; without it
the request uses the `system` database, so send the header when your lock lives
in another database. The full route list is in [api.md](api.md).

## Common tasks

**Take the lock or give up immediately.** This is the right shape for a
scheduled job that should simply not run twice.

```bash
qrdb lock trylock jobs/nightly-report --ttl 300 || exit 0
```

**Wait for the lock.**

```bash
qrdb lock acquire jobs/nightly-report --ttl 300 --wait 60 --timeout 60s
```

Set `--timeout` too: on every transport except Unix (the default), its default
of `10s` otherwise ends the wait early. Over REST and MCP a wait cannot
exceed 30 seconds.

**Always release, even on failure.**

```bash
KEY=jobs/nightly-report
OUT=$(qrdb lock trylock "$KEY" --ttl 300 --output json) || exit 0
TOKEN=$(echo "$OUT" | jq -r .fencing_token)
trap 'qrdb lock release "$KEY" --token "$TOKEN"' EXIT
```

**Hold a lock longer than its TTL.** Extend it on an interval comfortably inside
the TTL — a third is a reasonable rule.

```bash
while sleep 100; do qrdb lock extend "$KEY" --token "$TOKEN" || break; done &
```

If `extend` starts failing, you have lost the lock. Stop what you are doing.

**Use the fencing token where it counts.** Pass it to whatever the lock is
protecting, and have that thing remember the highest token it has accepted and
refuse anything lower:

```bash
run-the-report --fence "$TOKEN"
```

The protected service makes the check. The lock service cannot make it, because
only the service receiving the write sees a stale holder arrive late:

```go
// Pseudocode for a downstream service guarding a resource.
func (s *Store) Write(token int64, data []byte) error {
    s.mu.Lock()
    defer s.mu.Unlock()
    if token < s.highestToken {
        return &StaleTokenError{Token: token, Highest: s.highestToken}
    }
    s.highestToken = token
    return s.apply(data)
}
```

This is the step people skip, and it is the one that actually prevents
split-brain. Without it, a process that stalls past its TTL and then wakes up
will happily write over the new holder's work.

**Re-enter a lock you already hold.** With `--reentrant`, the same holder can
take the lock again; the count goes up and you must release once per
acquisition. Pass `--reentrant` and the same `--holder` every time, the first
included; otherwise the lock is refused as held. Every re-entry returns the
fencing token of the first one.

```bash
qrdb lock acquire cfg/rewrite --ttl 60 --holder worker-7 --reentrant   # token T
qrdb lock acquire cfg/rewrite --ttl 60 --holder worker-7 --reentrant   # token T, count = 2
qrdb lock release cfg/rewrite --token <T>                              # count = 1
qrdb lock release cfg/rewrite --token <T>                              # released
```

**See who holds what.**

```bash
qrdb lock status jobs/nightly-report
qrdb lock list --prefix jobs/
```

## Using the SDKs

The Go SDK exposes locks as `Client.Lock()`. A simple mutex:

```go
import (
    "context"
    "log"

    sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
    "github.com/jeremyhahn/go-qrdb/sdk/go/transport"
    "github.com/jeremyhahn/go-qrdb/sdk/go/transport/grpc"
)

func main() {
    t, err := grpc.New(
        transport.WithAddress("db.example.com:63003"),
        transport.WithTLS("client.pem", "client-key.pem", "ca.pem"),
    )
    if err != nil {
        log.Fatal(err)
    }
    client, err := sdk.NewClient(t)
    if err != nil {
        log.Fatal(err)
    }
    defer client.Close()

    ctx := context.Background()
    if err := client.Connect(ctx); err != nil {
        log.Fatal(err)
    }

    l, err := client.Lock().LockAcquire(ctx, &transport.LockAcquireRequest{Key: "myresource", TTL: 30})
    if err != nil {
        log.Fatal(err)
    }
    defer client.Lock().LockRelease(ctx, &transport.LockReleaseRequest{Key: "myresource", FencingToken: l.FencingToken})

    // Critical section, protected by the lock.
}
```

### Leader election

`LockAcquire` blocks until the lock is free, so a node waits for leadership by
acquiring and keeps it by extending well inside the TTL:

```go
func runAsLeader(ctx context.Context, client *sdk.Client, nodeID string) error {
    l, err := client.Lock().LockAcquire(ctx, &transport.LockAcquireRequest{
        Key: "leader", HolderID: nodeID, TTL: 60,
    })
    if err != nil {
        return err
    }
    defer client.Lock().LockRelease(context.Background(), &transport.LockReleaseRequest{
        Key: "leader", FencingToken: l.FencingToken,
    })

    ticker := time.NewTicker(20 * time.Second)
    defer ticker.Stop()
    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        case <-ticker.C:
            // An error here means leadership is lost: stop leader work.
            if _, err := client.Lock().LockExtend(ctx, &transport.LockExtendRequest{
                Key: "leader", FencingToken: l.FencingToken,
            }); err != nil {
                return err
            }
        }
    }
}
```

### Errors

The embedded transport returns the lock service's typed errors, and the network
transports rebuild them (see [api.md](api.md#status-and-error-mapping)):

```go
_, err := client.Lock().LockTryLock(ctx, &transport.LockAcquireRequest{Key: "resource", TTL: 30})

var held *sdk.LockHeldError
if errors.As(err, &held) {
    fmt.Printf("Lock held by %s\n", held.HolderID)
}

var notHolder *sdk.NotLockHolderError
if errors.As(err, &notHolder) {
    fmt.Printf("Stale token: expected %d, actual %d\n", notHolder.ExpectedToken, notHolder.ActualToken)
}

var notFound *sdk.LockNotFoundError
if errors.As(err, &notFound) {
    fmt.Println("Lock was released or never acquired")
}
```

### Releasing when the work is cancelled

Release with a context that the work's cancellation does not cancel:

```go
l, err := client.Lock().LockAcquire(ctx, &transport.LockAcquireRequest{Key: "resource", TTL: 30})
if err != nil {
    return err
}
defer func() {
    _ = client.Lock().LockRelease(context.WithoutCancel(ctx), &transport.LockReleaseRequest{
        Key: "resource", FencingToken: l.FencingToken,
    })
}()

return doWork(ctx)
```

### Avoiding deadlocks

The lock service does no deadlock detection: acquire locks in a consistent order,
and bound every blocking acquisition with a context deadline:

```go
ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
defer cancel()
l, err := client.Lock().LockAcquire(ctx, &transport.LockAcquireRequest{Key: "resource", TTL: 30})
if err != nil {
    return err // not acquired within 5 seconds, or refused
}
```

### TypeScript

```typescript
import { RestClient } from "@qrdb/sdk";

async function main() {
    const client = new RestClient("https://db.example.com:63002");
    await client.connection.connect("https://db.example.com:63002");

    const lock = await client.lock.acquire({ key: "myresource", ttl: 30 });
    try {
        await doImportantWork(lock.fencingToken);
    } finally {
        await client.lock.release({ key: "myresource", fencing_token: lock.fencingToken });
    }
}
```

## Troubleshooting

**`trylock` exits non-zero with "held by".** Somebody else holds the lock. That is
the answer, not an error. `qrdb lock status <key>` shows who.

**Release or extend fails with "caller is not the lock holder".** Your fencing token is stale:
your TTL expired, the lock was taken by someone else, and your token no longer
matches. Stop writing to the protected resource. Do not retry the release — the
refusal is what prevented you from releasing a lock you no longer own.

**The lock is stuck and nobody holds it.** Wait for the TTL. A crashed holder's
lock is released automatically when its lease expires; there is no manual
break-lock, deliberately.

**Your job ran twice anyway.** Two usual causes. Either the fencing token is
not being checked downstream — the lock narrows the window, and only the
resource checking the token closes it, so look for a stalled holder (long GC
pause, descheduled container, network partition) that outlived its TTL — or the
two runs were in different scopes and never contended at all. Compare the
`--database` each one used, and confirm both ran under the same tenant.

**You cannot see a lock somebody told you about.** `qrdb lock status` and
`qrdb lock list` answer for your own tenant and database only. A lock held by
another tenant is not visible to you and does not block you; a lock held in
another of your databases needs `--database` to see.

**Every lock command fails with "service: lock: not implemented on this
server".** The database lives on a dedicated non-raft store, which has no lease
service to expire a lock. Use a database on the default store, in either mode.

**A lock is still held after the server restarted.** That is deliberate: the
lock's lease survives the restart, and its countdown resumes from its last
checkpoint, or from a full TTL when it has none. A holder that is still running
keeps renewing; one that died loses the lock when that TTL runs out.

**`acquire` times out.** Raise `--wait` and `--timeout` together, or use
`trylock` and skip the run. The shorter of the two ends the wait. The Unix
transport ignores `--timeout`.

**`acquire` or `trylock` fails with "holder_id is required".** The MCP transport
does not generate a holder. Pass `--holder`.

**Locks do not show up in `qrdb kv list`.** By design — lock records live under
the internal prefix `__sys:lock/`, so they can never collide with your keys.
Use `qrdb lock list`.

**How long should the TTL be?** Long enough to cover the worst realistic pause
of your critical section, and no longer — the TTL is also how long a crashed
holder blocks everyone else. If the section can genuinely run long, use a
shorter TTL with `lock extend` on a timer instead of one enormous TTL.
