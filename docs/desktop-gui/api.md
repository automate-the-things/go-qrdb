# Desktop GUI — API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

**The GUI adds no server API.** That is the design: both of its transports reach
the same surfaces every other client uses.

## Capability matrix

| Capability | REST | gRPC / Unix | QUIC | MCP | Embedded | `scp` permission |
|---|---|---|---|---|---|---|
| Everything the GUI does (browser path) | the ordinary REST API **+ CORS** | — | — | — | — | the same permissions as any REST client |
| Everything the GUI does (desktop path) | — | — | — | — | Wails IPC → Go bindings → `sdk/go` → the embedded server, or a remote `qrdbd`, per the connection profile | the same permissions |
| A GUI-only endpoint | **none exists** | — | — | — | — | n/a |

**There is deliberately no privileged GUI surface.** A GUI user can do exactly
what a CLI user holding the same certificate can do, and nothing more.

The only server-side accommodation is **CORS** on the REST API, so a browser
can reach it.

## The two client paths

| Path | Chain |
|---|---|
| Desktop | Svelte → `@qrdb/sdk` `WailsClient` → Wails IPC → Go bindings (`cmd/qrdb/bindings_*.go`) → `sdk/go` → the embedded `qrdbd`, or a remote `qrdbd`, per the connection profile |
| Browser | Svelte → `@qrdb/sdk` `RestClient` → `fetch()` + JSON → `pkg/api/rest` (+ CORS) → `qrdbd` |

`getClient()` auto-detects the runtime and returns the right one. Frontend code
does not branch.

## `@qrdb/sdk`

The TypeScript package mirrors the Go SDK's shape: a client interface, per-area
service interfaces, a factory, two transport implementations, watch streaming,
and a typed error hierarchy — transport, service, vector, management and feature
errors, so a frontend can tell "the server refused" from "the connection
failed".

Full reference: [typescript-sdk/](../typescript-sdk/).

## Authentication

**mTLS at the TLS handshake; no login endpoint, no password field, no token.**
The identity shown in the GUI header is the client certificate's Subject CN.

## Capability gating

Views follow the server's reported capabilities
(`GET /capabilities`, permission `admin:capabilities` — see
[../configuration/api.md](../configuration/api.md#capability-profile-response)). A
capability the server does not have produces no view, rather than a view that
errors on use.

### etcd on a database

The etcd v3 listener is a per-database setting carried in the ordinary
create and update requests (`protocol.etcd`); the GUI adds no route for it.

**Create wizard, Protocols step.** The `etcd` toggle shows only where the
server can serve it: a raft server, the Raft storage backend chosen at the
Storage step, and `etcd` reported in `/capabilities`. When the capabilities
call is refused or fails, the toggle stays hidden and, on a raft server with
the Raft backend chosen, the step shows the call's error instead ("etcd is not
offered: the server's capabilities could not be read: \<error\>",
`db-wizard-etcd-capabilities-error`). With the toggle on, two fields appear:

| Field | Request field | Rule |
|---|---|---|
| etcd listen address | `protocol.etcd.listenAddr` | required; Next is disabled while it is empty |
| Advertised client URLs | `protocol.etcd.advertiseClientUrls` | comma-separated, optional; omitted when empty |

Where the toggle is not offered, the wizard sends no `protocol.etcd`.

The wizard sends `replicas`, `dedicatedWal` and the `raft` block only for the
Raft backend. The server refuses each on any other backend
(`RaftOptionsRequireRaftBackendError`), and refuses etcd on a non-raft backend
too (`EtcdRequiresRaftBackendError`), or on a binary without etcd ("not
compiled in").

**Database page.** The recorded setting is always shown: `etcd: configured`
when `protocol.etcd.enabled` is true, `etcd: off` otherwise. "Configured"
means the setting is recorded, not that a listener is serving: no API reports
the listener's state, and the page says so. When on, it also shows the listen
address and advertised client URLs (`none` when empty).

The edit controls show only when none of these applies. The page names the
first one that does as `Not available: <reason>.`:

| Reason shown | Condition |
|---|---|
| standalone node | the connected server is not in raft mode |
| the database's backend is not raft | the database's `backend` is not `raft` |
| the server's capabilities could not be read: \<error\> | the `/capabilities` call is refused or fails; the page also shows the call's error in the `db-etcd-capabilities-error` alert |
| etcd is not compiled into this server | `/capabilities` reports no `etcd` |

## Versioning

Not applicable — this feature introduces no routes. The npm package is versioned
independently of the server; see
[typescript-sdk/](../typescript-sdk/).
