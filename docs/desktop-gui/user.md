# Desktop GUI — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-10-26 at main 851fd06fc3
> Conflicts with this document are defects. Fix them here first.

The same binary that gives you the CLI also gives you a desktop application, and
the same frontend runs in a browser against a remote server.

## Prerequisites

- A binary built with the GUI: `make build-client`. Without the `desktop` build
  tag there is no GUI, and the binary runs as a CLI.
- A display. On Linux that means `DISPLAY` or `WAYLAND_DISPLAY`; on macOS
  anything that is not an SSH session; on Windows, always.
- **Client certificates.** There is no login screen — authentication is mTLS.

## Launching it

```bash
qrdb            # no arguments, with a display: the GUI opens
qrdb kv get x   # a verb: the CLI runs
```

Over SSH on macOS you get the CLI, because `SSH_TTY` is set. That is deliberate.

## First run

1. **Add Server** opens by itself when there is no saved connection. Choose
   **Create Embedded Server** (a server inside this application: its data
   directory, Raft discovery if you want a cluster, and the encryption barrier)
   or an external server (transport, address, and the CA, certificate and key
   files).
2. In a browser, a server that has never been initialized opens the
   initialization wizard instead: the barrier (none, passphrase or Shamir), the
   share holders when it is Shamir, and the first admin credential.

After that, if the server is sealed you get an unseal prompt; otherwise the
full application.

**Keeping an audit trail.** The embedded server can keep the same compliance
audit trail as a qrdbd node: set `audit` to `{"enabled": true}` in its saved
configuration, and it records to `audit-events.ndjson` in the data directory
(or `path`, relative to the data directory). It is off by default. Once it is
on, a trail that cannot be opened -- a full disk, a directory in its place --
stops the server from starting rather than running without it.

## Creating a database

**New Database** opens the database wizard: name and engine, storage, Raft
settings on a Raft server, wire protocols, the encryption barrier, a summary,
then creation.

The barrier is off unless you choose one. Choosing **Shamir** asks how many
holders there will be (N, at most 255) and how many of them unseal the
database together (M, at least 2), both whole numbers. After the database is created, sealed, the wizard asks you to
enrol its N holders: for each, a username, a role and the certificate request
the holder generated on their own machine. The wizard shows each holder's
issued certificate for you to pass on, and once all N are enrolled,
**Initialize** splits the key and seals one envelope to each holder. Holders
then claim their envelopes, and later unseal the database, on their own
machines with their own keys and the qrdb CLI; the wizard never handles a
share or a holder's key. If the server cannot build a Shamir barrier -- it has no
share-holder custody configured -- the create step shows the server's reason
and no database is created. Closing the wizard before **Initialize** leaves
the database sealed until you finish enrolling its holders: open the
database's view, where **Share Holders** shows who is enrolled, the forms for
the rest and **Initialize**, or use the CLI. A database takes exactly N
holders before it is initialized: the server refuses one more, wherever it is
enrolled from. Until then **Remove** takes a holder off -- they hold no share
yet -- and frees their place; after initialization a holder is removed by
revocation, which the remaining holders complete.
Choosing **Passphrase** asks for the
passphrase twice; it is sent once, when the database is created, and the
application does not keep it or show it again. You need it to unseal the
database, so store it safely. A per-database barrier needs the database's own
data directory, set in the storage step.

## Everyday use

The application shows what the server can actually do — views are gated on the
server's reported capabilities, so a server without vectors has no vector view.
Your identity appears in the header, read from your client certificate.
Every SDK operation the server offers has a place in the application (see the
[UI coverage matrix](../gui/coverage-matrix.md)): the Data tab browses keys and
their revisions, the Users view invites users and manages certificate bindings,
**Redeem Invitation** in the connection manager accepts an invitation, and the
admin area manages volume pools, tenant trust anchors and database holders.
The Verifiable Logs tab creates logs, appends and reads entries, proves
inclusion and consistency, signs heads, rotates the head-signing key and
expires bodies.

### Keys and seal

Two admin pages manage the server's keys; each sheet has its own deep link.

- **Keys and seal** (`#/keys/seal`): the system barrier's seal state, with
  unseal and seal (a passphrase barrier from the page; a Shamir barrier
  shows how its holders submit the quorum), the cluster seal status,
  encryption set-up (configure, or enable on an unencrypted server) and
  change passphrase. **Share holders** enrols holders from a CSR, lists them
  with the quorum (M of N) and starts a holder rekey. **Recovery holders** enrols
  recovery holders, and generates or deletes the recovery key (one share
  sealed to each recovery holder; the SO PIN when the server asks for it).
  **Ceremony** shows the initialization ceremony's timeline and signs a CSR
  (`?sheet=sign-csr`). **Tenant keys** shows the tenant keyring's algorithm,
  current version and each version's state, rotates in a new version,
  retires an old one and rewraps a ciphertext (`?sheet=rewrap`); no key
  material reaches the page.
- **Credentials** (`#/keys/credentials`): the stored credentials and the
  active strategy. A credential opens in a sheet
  (`?sheet=credential:<name>`) with its versions, rotate, garbage collection
  of expired versions, delete and its scheduled rotation policy; **New
  credential** (`?sheet=new-credential`) stores one.

The recovery key, the tenant keyring and the rotation policy are reached over
REST only: in the desktop app these sections say the client cannot manage
them and point to the web console or the `qrdb` CLI. Root tokens have no API,
so no page.

## In a browser

The same frontend runs against a remote `qrdbd` over its REST API. Nothing
special is needed server-side beyond CORS being enabled, and your browser
needs to present a client certificate as usual.

## Upgrading an embedded store

The embedded server now resolves every database the way `qrdbd` does, under
your `(tenant, database)` namespace, so named databases other than the system
database work over the embedded connection. Collections an earlier desktop
build wrote into its embedded store carry no such namespace, and they are not
listed after the upgrade; nothing moves or deletes them. Export them with the
earlier desktop build and re-import them with this one -- see
[Collections belong to your tenant](../collections/user.md#collections-belong-to-your-tenant).

## Building

```bash
make install-frontend
make build-frontend
make build-client        # single binary, all assets embedded
make dev-gui             # hot reload while developing
```

`build-client` embeds the frontend, so the binary is self-contained — there is
nothing to install alongside it.

## Troubleshooting

**`qrdb` with no arguments printed CLI help instead of opening a window.**
Either the binary was built without the `desktop` tag, or no display was
detected. On macOS over SSH the latter is intentional.

**"GUI unavailable".** The build lacks the `desktop` tag. It requires CGO;
rebuild with `make build-client`.

**`--transport embedded` fails.** The CLI does not run an embedded server;
every verb given that transport fails. Open the GUI and use **Create Embedded
Server** instead.

**The GUI shows fewer views than you expect.** Views are gated on the server's
capabilities. Check `qrdb admin capabilities`: the feature is either not
compiled in, gated by the run mode, or disabled in config.

**It is stuck on an unseal prompt.** The server is sealed. Unseal it — see
[../barrier-seal/user.md](../barrier-seal/user.md).

**There is no username or password box.** Correct. Authentication is mTLS at the
TLS handshake. If you cannot connect, the problem is your certificate, not a
missing credential prompt.

**You are worried the GUI can do more than the CLI.** It cannot. There is no
GUI-only API; both paths use the same surfaces, and you have exactly the
permissions your certificate's user holds.

**The desktop app is holding your data.** In embedded mode it is: the data
directory and the barrier are on your machine, whether the embedded server runs
alone or joins a Raft cluster. Treat it as a server node, including for
backups.
