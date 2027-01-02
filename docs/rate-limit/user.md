# Rate Limiting — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

This feature has three audiences: the **operator** who bounds how fast any
one client address may call a node, the **embedder** who wires qrdb into a
process and decides which operations need a capacity bound, and the **API
caller** who occasionally gets told to slow down. The per-address limit is
one section of the node's configuration file and has no flag. Per-permission
policies are declared in Go code and have no command, flag or configuration
key — see [api.md](api.md).

## For an operator: limiting each client address

Every listener a node runs -- REST (gRPC-Web included), gRPC, native QUIC,
MCP, the Unix socket, a database's etcd v3 listener, and the MySQL and
PostgreSQL wire listeners -- admits
a request against its client address's
token bucket before authenticating it, so a flood of handshake, login or
enrollment attempts is bounded before any principal exists. Set it in the
node's configuration file:

```yaml
transport:
  client_rate_limit:
    rate_per_second: 50   # sustained requests per second, per client address
    burst: 100            # requests one address may make at once
    trusted_proxies:      # optional: proxies whose forwarding header is believed
      - address: 192.0.2.0/24
        header: x-forwarded-for   # the one field this proxy appends to
      - address: 198.51.100.7
        header: forwarded         # RFC 7239
```

- Absent, or with `rate_per_second` and `burst` both zero, no limit applies.
  Setting either one requires both to be positive; `trusted_proxies` without
  them is refused at startup.
- An IPv4 client is keyed by its address, an IPv6 client by its `/64`
  prefix. A link-local client is keyed by its `/64` on the interface it
  reached the node on, so clients on two links never share a bucket. Every local Unix-socket caller shares one bucket of its own: a
  Unix socket carries no client address to tell its callers apart.
- The bucket belongs to the node, not the listener: a client that spends it
  over REST is refused over gRPC, QUIC, MCP, MySQL and PostgreSQL too.
- A MySQL or PostgreSQL client is charged once when it connects and again for
  every statement it sends. A prepared statement is charged when it is prepared
  and each time it runs.
- Behind a reverse proxy or load balancer, list it in `trusted_proxies`;
  otherwise every client it forwards shares the proxy's bucket. A client's
  own `Forwarded` or `X-Forwarded-For` header is never read from a peer
  that is not listed.
- Each listed proxy names the one header it appends to, `forwarded` or
  `x-forwarded-for`, and only that field is read on its behalf: a client
  behind an `x-forwarded-for` proxy that sends its own `Forwarded` header
  is not believed, and the other way round. A malformed or exhausted field
  ends the walk at the last trusted hop, which is then charged. Two
  overlapping entries that name different headers are refused at startup.
- A replica forwarding a request to the leader is such
  a peer too, and by design the leader charges the forwarding node: the
  replica already charged the client when the request arrived. List the
  cluster's nodes if the leader should charge the original client as well.

An embedder sets the same thing as `Transport.ClientRateLimit` on the
node's `config.Config` (`sdk/go/server.ClientRateLimitConfig`).

### Try it

Add the `transport.client_rate_limit` section to the YAML file you start the
node with. For a trial, use a small burst and a slow refill:

```yaml
transport:
  client_rate_limit:
    rate_per_second: 0.1
    burst: 5
```

Start the node with that file:

```sh
qrdbd start --config /path/to/qrdbd.yaml
```

The admin HTTP port defaults to 63002 (`--admin-port`). Call `GET /health`
from one address until the bucket is empty. Use the CA certificate your
node's clients trust for `--cacert`:

```sh
for i in 1 2 3 4 5 6 7 8; do
  curl -s -o /dev/null -w '%{http_code}\n' \
    --cacert ca.pem https://127.0.0.1:63002/health
done
```

The first requests answer `200`. Once the burst is spent, the node answers
`429`. To see the wait, print the headers of one refused request:

```sh
curl -i --cacert ca.pem https://127.0.0.1:63002/health
```

The response carries `Retry-After` (seconds) and a JSON body that names the
client address. A `qrdb` command run from the same address is refused too,
with a message naming the rate limit. A caller on the Unix socket is still
served, because it has its own bucket. After the wait, the same request
succeeds. Remove the section, or raise the numbers, before you serve real
traffic.

## For an embedder: declaring a limit

Declare a `Policy` for the permission you want bounded, and pass the
resulting `Registry` when building the process's auth middleware:

```go
import (
	"github.com/jeremyhahn/go-qrdb/pkg/auth/wiring"
	"github.com/jeremyhahn/go-qrdb/pkg/permission"
	"github.com/jeremyhahn/go-qrdb/pkg/ratelimit"
)

policies := ratelimit.NewRegistry()
policies.Register(permission.KVPut, ratelimit.Policy{
	RatePerSecond: 100, // sustained requests per second, per caller
	Burst:         200, // requests a caller may make instantaneously
})

mw, err := wiring.BuildAuthMiddleware(wiring.AuthMiddlewareConfig{
	Enabled:           true,
	RoleService:       roleService,
	UserService:       userService,
	RateLimitPolicies: policies,
	// RateLimiter is optional — leave it nil to get the production
	// token-bucket engine, or supply your own if you already run one
	// shared across other subsystems.
})
```

That is the whole surface. No further wiring is needed per transport: every
one of REST, gRPC, the unix-socket gRPC listener, QUIC, MCP and the
embedded transport already
calls through the same authorization function this `Policy` is checked
inside, so declaring it once throttles the permission everywhere it is
reachable.

`Register` panics on an empty permission, a policy whose rate is not a
finite positive number or whose burst is not positive, and a second registration for the same permission. Fix these
at startup; they are never silently accepted.

**Only declare permissions that actually need a bound.** A permission with
no `Policy` is simply unthrottled — see
[architecture.md](architecture.md) for why that is the deliberate default
rather than a gap to fill in for every permission in the registry.

**The no-login verbs have a bucket too.** Health, invitation redemption and
registration are served before anyone authenticates
(`pkg/api/publicverbs.Table`), so they never reach that authorization
function. The table gives each one its own rate-limit dimension:

- Health is charged against a `Policy` registered for
  `permission.AdminHealth` (`admin:health`). Every transport does this: REST
  `GET /health`, gRPC and unix-socket `Health`, QUIC `admin.Health` and MCP
  `qrdb_health`. Health needs no grant of `admin:health`.
- Registration (REST `POST /v1/registrations`, gRPC and unix-socket
  `Register`, QUIC `user.Register`, MCP `qrdb_register`) is charged against a
  `Policy` registered for `permission.UsersCreate` (`users:create`).
- Invitation redemption (REST `POST /invitations/redeem`) is charged against no
  `Policy`. It throttles itself with its own buckets; see
  [architecture.md](architecture.md#trust-boundaries).

Both charges are keyed by the caller's client address, since no principal
exists yet. With no `Policy` for the permission, the verb is bounded only by
the node's client-address limit above.

**Picking a number.** `RatePerSecond` and `Burst` are your call, not a
derived constant — there is no protocol fact to compute a request-frequency
budget from the way, for example, a request-body-size bound can be derived
from a maximum entry size. Base it on what the operation and its backing
store can actually sustain per caller, and revisit it if it turns out to be
wrong; changing it requires a process restart.

## For an embedder: refusing a connection before its TLS handshake

`server.WithPreHandshakeAdmission` passes one check that every QUIC listener
of the server, REST over HTTP/3 and native QUIC, asks before it spends a TLS
handshake on a new connection. This one gives each IPv4 address, and each IPv6
`/64`, 5 connections a second:

```go
import (
	"errors"
	"net"
	"net/netip"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/server"
)

limiter := sdk.NewTokenBucketLimiter() // Close it after the server stops.
policy := sdk.RateLimitPolicy{RatePerSecond: 5, Burst: 20}
errTooMany := errors.New("too many connections")

admission := server.WithPreHandshakeAdmission(func(remote net.Addr) error {
	peer, err := netip.ParseAddrPort(remote.String())
	if err != nil {
		return err
	}
	ip, bits := peer.Addr().Unmap(), 32
	if ip.Is6() {
		bits = 64 // One host can use every address of its /64.
	}
	key, err := ip.Prefix(bits)
	if err != nil {
		return err
	}
	if ok, _ := limiter.Allow(key.String(), policy); !ok {
		return errTooMany
	}
	return nil
})
```

Pass `admission` with the server's other options, and to
`node.ServeSealedWindow` too if the node opens that listener. A refused client sees
`CONNECTION_REFUSED`, without the error's text. The check must return quickly,
never block, and be safe for concurrent use. The address may be forged, so
refuse on it but do not trust it: an attacker can spend another address's
budget. The TCP listeners and the cluster's Raft transport do not ask the
check.

## For an API caller: what a refusal looks like

If the operation you are calling has a declared `Policy` and you exceed it,
you get told to slow down rather than that you are not allowed to do it at
all:

- **REST**: `429 Too Many Requests`, with a `Retry-After` header giving the
  number of seconds to wait, and a JSON body naming the refusal.
- **gRPC / unix-socket gRPC**: `codes.ResourceExhausted`, distinct from
  `PermissionDenied` — your credential and your grant are both fine, so
  retrying after the indicated wait is the correct response, not
  re-authenticating.
- **QUIC**: status `StatusResourceExhausted`, with the permission and the
  reason in the frame.
- **MCP**: error code `RESOURCE_EXHAUSTED` (−32008) in the tool result,
  with the refusal text.
- **Embedded (Go)**: a `*middleware.RateLimitedError` carrying the
  permission, subject, tenant and `RetryAfter`.

The node's client-address limit refuses the same way on each transport,
with a message naming the address rather than a permission
(`*server.ClientRateLimitedError` in Go). The Go SDK and the CLI report it
at `Connect`, as the refusal it is, rather than as a failed connection. A
MySQL client gets error 1226 (`ER_USER_LIMIT_REACHED`, SQLSTATE `42000`); a
PostgreSQL client gets SQLSTATE `08004` when it connects and `53400` for a
statement, after which its session stays open.

**What to do**: back off for at least the duration the refusal names (REST's
`Retry-After` header, the RetryInfo detail on gRPC, the Unix socket and QUIC,
`retry_after_seconds` on MCP, or `RetryAfter` on the embedded error), then retry the same request. A refusal here never means
your request was malformed or your grant was insufficient — those are
different error classes with different codes.

## Troubleshooting

**A caller keeps getting throttled well under what you expect its traffic
to be.** Rate limiting is scoped per **(tenant, subject, permission)**
triple — check whether the caller is issuing requests as several distinct
identities you did not expect to share one budget, or as one identity you
expected to have a higher `Burst` than it was given.

**An identity with no tenant set shares a budget with one naming the
system tenant explicitly.** An empty `TenantID` IS the system tenant for
rate-limiting purposes (the same rule `tenant.FromContext` uses elsewhere):
the two are folded onto one bucket before it is keyed, so they cannot be
two separate budgets to alternate between.

**Throttling behaves differently right after a restart than it did before.**
Buckets are in-memory only; a restart resets every caller's bucket to full
burst. This is not persisted state, and is not meant to be.

**A throttled caller is admitted again early on a node that sees very many
callers.** One limiter holds at most 65536 keys. Past that a new key takes the
place of a bucket close to full again, and the key that lost it starts over at
full burst.

**You expected a caller connecting through two different nodes to share one
budget, and it did not.** Rate limiting is enforced **per node**, not
cluster-wide — see
[architecture.md](architecture.md#what-this-feature-deliberately-does-not-do). A caller load-balanced across nodes gets
one bucket per node it reaches, not one shared bucket for the cluster.

**You declared a `Policy` and nothing changed.** Confirm the permission
string matches exactly what the transport resolves for the route, gRPC
method, or MCP tool you are calling — `Registry.Lookup` is an exact match on
`permission.Permission`, not a prefix or pattern match.

**The node refuses to start after you called `RegisterMethod`.** Only the REST,
gRPC and Unix-socket listeners enforce per-method rules. The node refuses to
start on one while the QUIC or MCP listener is enabled, or while authentication
is disabled. It also refuses a rule on a built-in operation or on a method no
module serves. Declare the rule on the method's permission with `Register`
instead. See [engineering.md](engineering.md#known-gaps).
