# Clustering — User Guide

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

Forming a cluster, watching it, changing its membership, and moving shards
around when the load goes lopsided.

## Prerequisites

- **Raft mode.** Standalone has no cluster; the verbs refuse with
  `requires mode: raft`. See [../run-modes/user.md](../run-modes/user.md).
- A reachable server, client certificates, and the `admin:*` /
  `rebalance:*` permissions for what you do. Adding and removing replicas are
  separate grants from reading peers.

## Network ports

Every port `qrdbd start` listens on — Raft, the API transports, the trust
anchor and CSR join, SQL, etcd, discovery — with its flag, YAML key, default,
build tag and who must reach it, and what that means for a firewall, is the
pinned port set in
[../cluster-verification/user.md](../cluster-verification/user.md#pinned-port-set).
A test keeps that list exactly true.

The two you use most: Raft runs over QUIC (UDP) on `--listen`, default
`0.0.0.0:63001`. The REST admin API runs on `--admin-port`, default `63002`.

## Forming a cluster

### Start a three-node cluster with static peers

This is the shortest path. It uses static discovery on one host, with each node
on its own ports. For real hosts, give each node its own address and keep the
default ports.

1. Create a CA and one certificate per node. Each certificate must be ECDSA
   P-256, carry both `serverAuth` and `clientAuth` extended key usages, and
   have a URI SAN `spiffe://qrdb.cluster/node/<raft-address>` (the trust domain
   is `--cluster-trust-domain`, default `qrdb.cluster`). Create the CA (`ca-key.pem`,
   `ca.pem`) as in the
   [one-node walkthrough](../firstboot/user.md#walkthrough-one-node-from-your-own-certificates),
   then one certificate per node:

   ```bash
   # One certificate per node. The SAN address must equal the node's --raft-address.
   issue() { # <n> <raft-address>
     openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "node$1-key.pem"
     openssl req -new -key "node$1-key.pem" -subj "/CN=node-$1" -out "node$1.csr"
     printf '%s\n' \
       "subjectAltName=IP:127.0.0.1,URI:spiffe://qrdb.cluster/node/$2" \
       'keyUsage=critical,digitalSignature' \
       'extendedKeyUsage=serverAuth,clientAuth' > "node$1.ext"
     openssl x509 -req -in "node$1.csr" -CA ca.pem -CAkey ca-key.pem -CAcreateserial \
       -days 30 -sha256 -extfile "node$1.ext" -out "node$1.pem"
   }
   issue 1 127.0.0.1:63001
   issue 2 127.0.0.1:63011
   issue 3 127.0.0.1:63021
   ```

2. Print each node's identity:

   ```bash
   qrdbd node-identity --cert node2.pem    # prints spki:<hex>
   ```

3. Start each node with its own replica ID, ports and data directory, the
   peer list, and the identities of the others (a node's own entry may be
   left out). Node 1:

   ```bash
   qrdbd start --replica-id 1 --data-dir ./data/node1 \
     --listen 127.0.0.1:63001 --raft-address 127.0.0.1:63001 \
     --admin-port 63002 --grpc-port 63003 \
     --discovery static \
     --peers 1=127.0.0.1:63001,2=127.0.0.1:63011,3=127.0.0.1:63021 \
     --member-identities "2=spki:<hex>,3=spki:<hex>" \
     --tls-ca-file ca.pem --tls-cert-file node1.pem --tls-key-file node1-key.pem
   ```

   Node 2 uses `--replica-id 2`, `--listen`/`--raft-address 127.0.0.1:63011`,
   `--admin-port 63012` and `--grpc-port 63013`. Node 3 uses `--replica-id 3`,
   `63021`, `63022` and `63023`.
4. When a leader is elected, initialize the cluster once, against any node.
   `qrdb` refuses a PIN file that you do not own or whose mode is wider than
   0600, so set the mode when you create each file:

   ```bash
   umask 077
   printf '%s' 'change-me-so-pin'   > so.pin
   printf '%s' 'change-me-user-pin' > user.pin

   qrdb --transport rest --server https://127.0.0.1:63002 --ca-file ca.pem \
     init --so-pin-file so.pin --user-pin-file user.pin \
     --barrier-strategy none --admin-generate
   ```

   `--barrier-strategy none` stores data unencrypted. For encryption at rest
   use `passphrase`, the default strategy, and give the passphrase with
   `--passphrase` or in `QRDB_PASSPHRASE`.

5. Check it:

   ```bash
   curl --cacert ca.pem https://127.0.0.1:63002/v1/config/initialized
   qrdb --transport rest --server https://127.0.0.1:63002 --ca-file ca.pem \
     admin peers
   ```

The result is replicated; every node leaves "awaiting admin credential" when
the admin binding commits. A cluster on certificates you supply has no cluster
CA to hand out, so it never binds ports 63006 or 63007; to join a node without
issuing its certificate by hand, see
[Adding a node](#adding-a-node-member-side-csr-join). A single-node first run is
in [../firstboot/user.md](../firstboot/user.md). To give one tenant's databases
their own replicated Raft groups on this cluster, see
[../deployment/user.md](../deployment/user.md#run-dedicated-raft-databases-across-nodes).

Every node must use the same `--cluster-trust-domain`
(`auth.cluster_trust_domain`): nodes check each other's certificate SAN against
it. The defaults of the flags used above are `--replica-id 1`,
`--listen 0.0.0.0:63001`, `--raft-address 127.0.0.1:63001`, `--admin-port 63002`,
`--grpc-port 63003` and `--discovery static`; `--peers`, `--member-identities`
and the `--tls-*-file` flags have none. On separate hosts always set
`--raft-address`, because its default is a loopback address.

### Discovery methods

Nodes find each other with one of four discovery methods, configured on the
daemon (`--discovery`, default `static`):

| Method | How peers are found | Use it when |
|---|---|---|
| `static` | a fixed list in `raft.peers` (`--peers id=address`) | you know the members up front |
| `dns` | DNS SRV at `{service}.{proto}.{domain}` (default `_raft._udp`) | Kubernetes headless Services, or any DNS-driven fleet |
| `multicast` | authenticated UDP announcements | a flat LAN with no DNS |
| `token` | registration with a shared-token HTTP discovery service | etcd-style bootstrapping |

**Multicast needs a secret you choose.** Announcements are HMAC-authenticated
and `discovery.multicast_secret` (`--multicast-secret`) has no default —
without one the method does not run. That is deliberate: a shipped default
secret is not authentication.

Kubernetes needs no special method — point `dns` at a headless Service.

With `static`, the shard starts from the list as given. With `dns`, `multicast`
and `token`, bootstrap runs: discover peers → validate addresses → add self →
check quorum → start the shard. The quorum is a majority of
`--cluster-min-peers` (default 3, so 2 nodes with this one counted). If
discovery finds fewer, bootstrap fails at the quorum check rather than starting
a cluster that cannot commit.

### Every node needs the other nodes' identities

A replica accepts Raft traffic only from a member whose **identity** it was
given. An identity is a hash of the public key in a node's transport
certificate, so it is collected from the certificates, not from the network:

1. Issue each node its certificate from the cluster CA.
2. Print each node's identity: `qrdbd node-identity --cert node2-cert.pem`.
3. Give every node the identities of the others, by replica ID:
   `raft.member_identities: "2=spki:…,3=spki:…"` (or `--member-identities`).
   A node's own entry can be left out; it is derived from its certificate.

A founding node must list every member of the initial cluster; a node started
with `raft.join: true` (`--join`) must know at least one existing member. A node
whose certificate a member signs (see "Adding a node: member-side CSR join"
below) gets the members' identities with the certificate and needs no list. It
keeps them in its data directory for later starts; an entry you do configure
takes precedence. Renewing a certificate on the same key keeps the identity; a
new key changes it. `--join` takes effect only with
`static` discovery.

A single-node cluster has no network transport and needs no identities. It
still records its own, from the certificate it holds, in the membership it
founds, so the cluster can grow later (see "Growing a one-node cluster" below).

### Adding a node: member-side CSR join

A joining node generates its own key **locally** and submits a certificate
signing request (CSR) to an already-admitted, unsealed member, which signs it
with the replicated cluster CA (Key A) and returns only the signed leaf
certificate. Neither the joiner's private key nor the cluster CA's private key
ever crosses the wire, in either direction.

Joining has two independent halves, and both must be configured on the
joining node:

1. **Fetch the trust anchor** — the CA **certificate** only — using one of the
   existing bootstrap methods: `--bootstrap-noise-key` or
   `--bootstrap-p256-key` (with `--bootstrap-noise-addr`), `--bootstrap-spki-pin` (with `--bootstrap-addr`),
   `--bootstrap-dane-dns`, or `--bootstrap-direct-url`.
2. **Submit the CSR** to an admitted member's join listener, over one of two
   transports:
   - Noise_NK or P-256: `--bootstrap-join-addr` with `--bootstrap-join-key`
     (Noise) or `--bootstrap-join-p256-key` (P-256, the one to use in FIPS
     mode) — that member's join-listener address and public key.
   - SPKI/Direct, plain HTTPS: `--bootstrap-join-url` (that member's admin
     HTTPS URL), pinned the same way `--bootstrap-spki-pin` pins the anchor
     fetch.

   Either transport normally needs a join token: a single-use,
   identity-bound secret an admin mints for this node's identity ahead of
   time (`qrdb admin join-token mint`, below) — never inline in YAML or on
   the command line. Pass it through `--bootstrap-join-token-file` (a file
   holding it) or `--bootstrap-join-token-env` (an environment variable
   holding it). The file must be owned by the user running `qrdbd` and
   unreadable by its group or by anyone else (mode 0600 or tighter); a
   group- or world-readable file, or a value too short to be a real token,
   is refused with a typed error rather than silently accepted.

   **Omit both flags instead, and the node queues for approval** — see
   [Approving a join without a token](#approving-a-join-without-a-token)
   below.

Configuring only the first half (an anchor-fetch method with none of the
join-transport flags) is refused at startup with `EnrollmentUnavailableError`,
before any dial or write.

**On the member doing the signing**, start it with `--cluster-join-enabled`
(refused at startup when the seal barrier is off: `seal.enabled` in the
configuration file, which has no flag).
This runs the Noise_NK join listener (`--cluster-join-listen-host` /
`--cluster-join-listen-port`, defaulting to `--host` and `63007`) and
registers the SPKI/Direct route (`/v1/enroll/join`) on the member's existing
admin HTTPS listener — no separate port for that transport. The route is
reachable only once the barrier is unsealed, because the cluster CA is: an
admitted member signs nothing while sealed. There is no admission-token flag
here: the member validates a presented token against whatever an admin has
minted into the replicated store, not a value it was configured with.

**Any admitted, unsealed member can be the one you point at** — not only
the node that originally generated the cluster CA. Every such member
registers `/v1/ca/bootstrap` and runs the Noise anchor listener from the
same certificate it already caches locally, so `--bootstrap-addr`,
`--bootstrap-join-url`, and `--bootstrap-noise-addr`/`--bootstrap-join-addr`
may all name whichever member is reachable, including after the original
node is gone for good. See
[architecture.md](architecture.md#every-admitted-unsealed-member-serves-the-anchor).

**Minting a token for the joining node:**

```bash
qrdb admin join-token mint node7.db.example.com:63001 --ttl 1h
# Token:      <opaque single-use token>
# ExpiresAt:  2026-10-03T18:00:00Z
```

The argument is the joining node's `--raft-address`, spelled the same way. The
leaf carries it as the node's identity, and `admin member add` looks the node up
by it: a token minted for another name gives a node that cannot be added.

Copy the printed token into the joining node's `--bootstrap-join-token-file`
(it is shown exactly once — there is no way to retrieve it again, only to
mint a fresh one). Minting requires permission `cluster:join_token`, held by
`Owner` and by the cluster `Admin` role by default — only the Admin grant survives strict separation of duties,
which is always on in a FIPS build and voids `Owner`; see
[barrier-seal/architecture.md](../barrier-seal/architecture.md#strict-separation-of-duties-and-clusterjoin_token-under-fips).

```bash
# Admitted member: sign joins over both transports
qrdbd start ... --cluster-join-enabled

# Joining node, Noise_NK
qrdbd start ... \
  --bootstrap-noise-key <hex> --bootstrap-noise-addr member1.db.example.com:63006 \
  --bootstrap-join-addr member1.db.example.com:63007 --bootstrap-join-key <hex> \
  --bootstrap-join-token-file /etc/qrdb/join-token.secret

# Joining node, SPKI/Direct
qrdbd start ... \
  --bootstrap-spki-pin <hex> --bootstrap-addr member1.db.example.com:63002 \
  --bootstrap-join-url https://member1.db.example.com:63002 \
  --bootstrap-join-token-file /etc/qrdb/join-token.secret
```

Add the joined node to the Raft group as usual once it starts
(`qrdb admin member add`, or dynamic membership) — or
`qrdb admin member add-observer` to bring it in as a non-voting observer
first, promoting it to a voter later with `qrdb admin member promote` once
it has caught up.

### Approving a join without a token

A node started with no `--bootstrap-join-token-file`/`-env` (join
transport flags still set) submits its CSR into a replicated approval
queue instead of presenting a token, and then **waits**, logging
periodically, until an operator decides:

```bash
# Joining node: no token flags at all
qrdbd start ... \
  --bootstrap-spki-pin <hex> --bootstrap-addr member1.db.example.com:63002 \
  --bootstrap-join-url https://member1.db.example.com:63002
```

From an admitted member, review and decide:

```bash
qrdb admin join-request list
# ID:           3fae8d0b...
# NodeURI:      spiffe://attacker.example/node/spoofed
# ReplicaID:    0
# SubmittedAt:  2026-10-05T12:00:00Z
# ExpiresAt:    2026-10-08T12:00:00Z

qrdb admin join-request approve 3fae8d0b... --node-id node9.db.example.com:63001
# OK
```

`NodeURI` is the joiner's own claim, shown for information only — `approve`
chooses the identity the leaf actually carries (`--node-id`, bound under
the cluster's trust domain), exactly as a minted token's bound identity
already is never the joiner's to choose. Give the node's `--raft-address`, as
for a token. The waiting node picks up the
decision on its next retry (every `--bootstrap-join-approval-poll-interval`,
default 15s) and finishes starting with a signed leaf.

To refuse instead:

```bash
qrdb admin join-request reject 3fae8d0b... --reason "unrecognized source"
# OK
```

The joiner's next retry is refused and it stops polling. An entry nobody
decides on expires after 72 hours and is then treated as absent — a
joiner still running retries into a fresh queue entry rather than being
wedged forever.

**If a node's admission lapses** — it was minted a token and never
completed the join before its issued certificate's validity window
passed, or it simply needs a new certificate long after its first one
expired — mint it a fresh token and run the join again exactly as above,
with the same node id. There is no separate "renew" command: a lapsed
admission does not block an ordinary mint or join, so the steps are
identical to a first-time join.

**To permanently retire a node identity** — after removing it from the
cluster, or when its certificate must be treated as revoked — so it can
never be (re-)admitted, even once its old certificate's lapse would
otherwise have let it renew:

```bash
qrdb admin join-token retire node7.db.example.com:63001 --reason "decommissioned"
# OK
```

A later `admin join-token mint` for the same node ID is refused permanently. Retiring
requires permission `cluster:join_identity_retire`, held only by `Owner` by
default.

**You can still add a node by issuing its certificate out of band**, without
either member running a join listener: generate an ECDSA P-256 key and a
certificate signed by the cluster CA, with the node's SPIFFE identity as a URI
SAN (`spiffe://<trust-domain>/node/<raft-address>`, both `serverAuth` and
`clientAuth` extended key usages, and the node's DNS names/IPs as SANs). Copy
`ca.pem`, the new certificate and the new key to the new node — never
`ca-key.pem` — and start it with `--tls-ca-file`, `--tls-cert-file` and
`--tls-key-file` instead of any bootstrap flag.

### Rotating the cluster CA

Rotate the cluster CA when its key may have been exposed, for example when a
copy of `ca-key.pem` exists on more than one node. Until the CA is rotated,
restrict network access to every node's admin port.

Rotate the cluster CA:

1. On the node that will hold the new CA, generate a new CA key and
   certificate. Keep the key on that node only.
2. Issue a new node certificate for every member from the new CA, as in the
   out-of-band issuance steps under
   [Adding a node](#adding-a-node-member-side-csr-join).
3. Build a trust bundle holding **both** CA certificates. Restart each member,
   one at a time, with `--tls-ca-file` set to that bundle and its new
   certificate and key. Both old and new certificates verify during this step.
4. Once every member presents a certificate from the new CA, restart each
   member with `--tls-ca-file` set to the new CA alone.
5. Delete `ca-key.pem` from every node except the one holding the new CA.
6. Reissue every client and Security Officer certificate that chains to the
   old CA.

### In FIPS 140-3 mode, use the P-256 bootstrap suite

If you run the daemon with `GODEBUG=fips140=only` (or `fips140=on`), the Noise
NK enrollment suite is unavailable: its handshake uses X25519, which is not a
FIPS 140-3 approved key-agreement scheme. The bootstrap listeners serve a second
suite, P-256 (`TSBOOT1_P256_AESGCM_SHA256`), that is approved and is the only
one they serve in FIPS mode.

- **The first node still advertises.** Its enrollment listener serves the P-256
  suite, writes `p256-key.hex` (not `noise-key.hex`) and logs
  `p256_public_key` plus a WARN saying Noise is excluded. Joining nodes pin that
  key with `--bootstrap-p256-key` (with `--bootstrap-noise-addr`), or reach its
  `/v1/ca/bootstrap` endpoint on the admin port.
- **The member join listener** (`--cluster-join-enabled`) does the same:
  `join-p256-key.hex`, logged as `join_p256_public_key`. Joining nodes pin it
  with `--bootstrap-join-p256-key` (with `--bootstrap-join-addr`).
- **`--bootstrap-noise-key` / `--bootstrap-join-key` on their own are refused at
  startup**, with an error that names FIPS and the P-256 flag to use instead.
  Given alongside a P-256 key or an approved method, they are dropped with a
  WARN.
- **Outside FIPS mode you may give both keys**; Noise is preferred where it is
  usable and P-256 otherwise.

`--bootstrap-noise-port` and `--bootstrap-noise-host` apply in FIPS mode too. The
SPKI/Direct join transport (`--bootstrap-join-url`, with `--bootstrap-spki-pin`
or `--bootstrap-direct-url` for the anchor) is TLS only and also carries no FIPS
restriction of its own.

## Watching the cluster

```bash
qrdb admin health            # is this node alive?
qrdb admin status            # detail
qrdb admin peers             # who is in each shard?
qrdb admin topology --output json
```

Over REST, `admin health` calls `GET /health`, which needs no credential, so a
load balancer can probe a node without one.

### Checking that replicas agree

Every replica of a shard applies the same log, so two replicas at the same
applied index must hold the same state. `admin state-hash` shows each local
replica's applied index and a SHA-256 digest of its state at that index. Ask
every node and compare:

```bash
for node in node1 node2 node3; do
  qrdb --server "https://$node.example.com:63002" admin state-hash --shard 1 --output json
done
```

Equal `applied_index` and equal `hash` means the replicas agree. Equal
`applied_index` with different `hash` means the replicas have diverged:
take the odd one out of service and replace its data from a healthy
replica. Different `applied_index` means a replica is still catching up, so
ask again. A busy shard rarely shows two nodes at the same index at once; to
compare it, pause writes to it or compare at the next quiet moment.

Isolated tenants' shards are listed under their tenant and hashed inside the
tenant's own barrier. Only tenants whose host is running on that node appear.
The command needs `admin:state_hash`, which only the system tenant can hold.

`admin replica-states` answers the same question with a 64-bit hash per
replica. Ask each node, on a shard that is not taking writes:

```bash
for host in node1.example.com node2.example.com node3.example.com; do
  qrdb --server "https://$host:63002" admin replica-states --shard-id 1
done
```

Each node answers only for its own replicas, so ask all of them. Rows of one
shard with the same `APPLIED INDEX` must show the same `HASH`; a replica with a
lower index is behind, not divergent. A disagreement read while the shard was
still applying writes can be an artefact of the read itself — read again once
it is quiet before treating it as divergence. The read holds each state
machine's read lock while it hashes every key, so it is a diagnostic, not a
metric to poll. It needs `admin:replica_state` from a `system`-tenant identity,
which no built-in role but Owner holds.

## Changing membership

**By hand:**

```bash
qrdb admin member add node4.example.com:63001 --shard-id 1 --replica-id 4 \
  --identity "$(qrdbd node-identity --cert node4-cert.pem)"
qrdb admin member remove 4 --shard-id 1
```

Leave `--identity` out for a node that joined with a token or an approval: the
member that signed its certificate recorded the key it signed for, and `member
add` uses that key. The address must be the one the token was minted for, or
the `--node-id` the request was approved with.

A node with a certificate issued out of band needs `--identity` once: the
cluster has never seen its key, and cannot learn it safely from the node
itself. Start such a node with `raft.join: true` and the existing members in
its `raft.member_identities`.

Once a node is a member, its identity is committed, and every later add of a
replica on that node — rebalancing, dedicated databases, re-adding it — looks
it up without you.

The first record of a node stands. A join or an add that gives a recorded
address another key, or that names a replica ID or a key recorded for another
address, is refused.

**Growing a one-node cluster.** A node started with itself as its only peer
runs no Raft transport, so nothing can reach it until it has one:

1. Restart the founder with the new node added to its peers
   (`--peers 1=node1.example.com:63001,2=node2.example.com:63001`). It keeps
   its data and its certificate, and now listens for Raft traffic.
2. Mint a join token for the new node's Raft address on the founder:
   `qrdb admin join-token mint node2.example.com:63001 --ttl 1h`.
3. Start the new node with the same peers, `--join` and the join flags above.
   It gets the founder's identity with its certificate.
4. Admit it: `qrdb admin member add node2.example.com:63001 --shard-id 1
   --replica-id 2`.

The founder's own identity is already in the membership it founded, so the new
member accepts its heartbeats and votes as soon as it is added. A cluster
founded by a release that did not record it cannot be grown this way; found it
again.

**`admin member remove` is a Raft reconfiguration only — it does not touch
the node's member-side CSR join identity.** A node removed this way, that
joined through a token (not `--tls-ca-file`/`--tls-cert-file`/
`--tls-key-file`), still holds a certificate the cluster CA will happily
chain-verify, and nothing stops it reconnecting until its certificate
expires. If the node is being decommissioned rather than simply moved,
also retire its join identity (`admin join-token retire`, above) so it
can never mint a fresh token or renew, with its old certificate or a
new one.

**Automatically.** The membership manager reconciles the Raft group as nodes
come and go, using leases and watches: each node holds a lease-backed member
entry and refreshes it; when a node dies the lease expires, the entry
disappears, and the leader reconfigures. A brand-new node still needs one
`qrdb admin member add` with `--identity`: the manager supplies no identity, so
it adds back only a node whose identity the cluster has committed.

It is **off by default**:

```bash
qrdbd start --dynamic-membership --cluster-min-peers 3
```

`--cluster-min-peers` sets the quorum floor, which is its majority (2 for the
default 3): the manager **refuses** to remove a replica when fewer registered
members than that remain. That guard is
the reason automatic membership is usable at all — without it a transient
network blip becomes a destroyed cluster.

## Taking a node out of service

```bash
qrdb admin drain
```

A drained node refuses new reads and writes until it is restarted. If it is
going away for good, remove it from the shard through another member.

## Rebalancing

Look before you move. The report tells you whether there is a problem:

```bash
qrdb rebalance report --output json
```

`imbalance_score` is the number to watch; `hotspots` names the nodes carrying
too much.

Generate a plan, read it, then run it:

```bash
qrdb rebalance plan --max-moves 10 --output json > plan.json
# read plan.json — each move names the shard, the source, the target and the bytes
qrdb rebalance execute < plan.json
```

`plan` only plans; it never moves data. `--dry-run` is accepted and changes
nothing. See [cli.md](cli.md) for the full flag list.

`--target-balance` is how far, in percent of the mean load, a node may be from
the mean. The plan stops once every node is within it, and is empty when they
all are already. `0`, the default, asks for as balanced as possible; a few
percent is usually a better goal than churning the cluster for the last point.
A value outside 0-100 is refused. `--max-moves` bounds the disruption.

A plan names only moves that can run. It leaves out the system shard, which
every node hosts, a shard with a single voter, and any target that already
holds a replica of the shard (voter, observer or witness) or was removed from
it.

The result reports moves completed, moves failed, and the imbalance you actually
ended up with. Each failed move is listed with the phase it failed in and why,
so a non-zero `moves_failed` can be acted on without reading node logs.

### What a move does

A move of a shared shard keeps the number of voters as it was:

1. The target is added as an observer. It has no vote yet, so a slow start does
   not touch the quorum.
2. The observer catches up with the leader.
3. It is promoted to a voter and has to be caught up as one.
4. Only then is the source removed.

**Start the replica on the target.** Nothing starts a shared shard there by
itself. The node running the move logs `rebalance: adding replica` with the
shard and the new replica ID; start that replica on the target with the admin
start-shard call and `join` set. Each wait for the new replica, in steps 2 and
3, gives up after 30 seconds without progress, or after 10 minutes in all. A
move sent over REST also ends with its request, after 60 seconds at most, and
the server sends no answer after 30. A client that gives up sooner ends the move
too: over REST and gRPC `qrdb` waits for `--timeout`, 10 seconds by default, so
raise it for a move.

The move runs on the shard's leader, and REST forwards the request there. When
the source is the leader it hands leadership over first.

**A move is one way.** A node removed from a shard can never hold that shard
again. A later plan does not name it as a target.

**A shard with one voter is not moved.** Add a second replica first.

### Moving a dedicated database's replica

A tenant with `raft` isolation has one Raft group per database, and the cluster
records which nodes hold it. A move of such a group differs in two ways:

- The target starts its replica by itself, from that record. You start nothing
  by hand.
- The source is removed as soon as the target is added as an observer. The move
  does not wait for the target to catch up. It is promoted to a voter later, in
  the background, so the group has one voter fewer until then.

So move one replica of a group at a time. Before the next move, wait until the
node that leads the group logs `placement reconciler: promoted observer
replica(s) to voting member`. `qrdb admin peers` lists the new replica as soon
as it is added and does not show whether it votes. To change how many replicas a
database has, see
[../deployment/user.md](../deployment/user.md#change-the-replica-count).

### When a move fails

This applies to a shared shard.

The source is still a voter and the shard keeps its quorum. The new replica is
left where the move got to, because removing it would shut the target out of
the shard for good. Running the same move again is refused, since the target
now holds a replica. Finish it by hand once the replica has caught up:

```bash
qrdb admin member promote 4 --shard-id 7   # the new replica, if still an observer
qrdb admin member remove 1 --shard-id 7    # the source
```

Running a plan again after its shared-shard moves completed changes nothing.
When the shards of one plan are led by different nodes, a later move can fail at
`leader-routing` with nothing changed: run the plan again for it.

## From the SDK

**`NewClusteredNode` returns once the cluster can serve.** A founder blocks
until a quorum of the founders has elected a leader and that leader has
committed in its term, so its first read succeeds. Start the founders within
about 15 seconds of each other: a founder that waits longer for its peers
fails with `*server.ShardLeaderWaitError` (no leader) or
`*server.ShardReadWaitError` (a leader that never committed), naming what it
saw. The constructor honours its `ctx`: cancel it to give up early. A sealed
founder waits the same way in `Unseal`; one that fails or is cancelled stays
sealed, and the next `Unseal` boots it. This re-seals the barrier even if it
was unsealed through a Shamir quorum ceremony rather than a single
credential: a cancelled boot seals the system barrier AND every tenant
barrier the cancelled attempt had already restored, so the retried `Unseal`
needs a fresh quorum of share holders to resubmit their shares -- the
ceremony's progress from the cancelled attempt is not retained.

```go
cc := client.Cluster()
members, _ := cc.Members(ctx, shardID)
leader, ok, _ := cc.Leader(ctx, shardID)

ch, _ := cc.WatchMembership(ctx, shardID)
for ev := range ch {
	// ev.Members, ev.Added, ev.Removed, ev.LeaderChanged
}
```

`WatchMembership` polls rather than streaming, so it works on every transport
including REST.

**Moving leadership by hand.** Ask the cluster to hand a shard's leadership to
another voter -- from the SDK on any transport, or from the CLI:

```go
err := client.Cluster().TransferLeadership(ctx, shardID, 2)
var timeout *sdk.LeaderTransferTimeoutError
if errors.As(err, &timeout) {
	// replica 2 did not take over within five seconds: it is stopped,
	// partitioned, or too far behind. Nothing changed; retry when it is back.
}
```

```bash
qrdb admin member transfer-leadership 2 --shard-id 1
```

The call returns once replica 2 leads the shard. Any node will do: a follower
forwards the call to the shard's leader. The timeout is the same typed error
whichever transport carried it -- on the wire it is the code
`LEADER_TRANSFER_TIMEOUT` (`503` / `UNAVAILABLE`), and the SDK rebuilds
`*sdk.LeaderTransferTimeoutError` from it, naming the shard, the replica that
led, the target and the bound. A replica the shard does not have, a shard the
leader does not run, and an observer, witness or removed replica are refused
(on an embedded node as `*sdk.UnknownReplicaError`, `*sdk.UnknownShardError`
and `*sdk.LeaderTransferTargetError`). Naming the current leader succeeds at
once. It needs the `admin:remove_member` permission, the same as removing a
member, and is system-tenant only.

The replica state hashes are a capability every SDK transport implements:

```go
hasher := client.Admin().(transport.ReplicaStateHasher)
resp, err := hasher.StateHashes(ctx, nil) // nil: every shard on this node
for _, r := range resp.Replicas {
	// r.TenantID, r.ShardID, r.ReplicaID, r.AppliedIndex, r.Records, r.Hash, r.Error
}
```

## Upgrading a cluster

Upgrade one node at a time, as for any rolling upgrade. A release that
introduces a new replicated command does not use it anywhere in the
cluster until every node, not just a given Raft group's current members, runs
a release that advertises it. A group whose current members all advertise the
feature is not enough on its own: a later membership change could still bring
in a node on an older release, and that node is caught up by REPLAYING the
group's committed log, which would already contain the new command. Gating on
cluster-wide activation rather than a group's current membership is what
keeps a half-upgraded cluster working and never diverging.

A cluster runs only **adjacent releases**: nodes on the same major.minor
release (any patch level), on consecutive minor releases of one major, or on
the last minor of major M and the first minor (`(M+1).0`) of the next. Upgrade
one minor release at a time; to cross several, roll the whole cluster through
each in turn. Every `qrdbd` built by `make build` or the Docker image carries
its release (`qrdbd version` prints it) and announces it when it enrols and in
its membership advertisement. A node whose release is not adjacent is refused
at both points with `release.GapError`, which names the channel
(`enrollment`, `raft-membership`, `key-delivery` or `replica-forwarding`) and both releases: a
joining node is refused before its join token is consumed, so the same token
works once the node runs an adjacent release (REST 409; the joiner exits with
the error), and a membership change that would place a replica on such a node
is refused (gRPC and QUIC `FAILED_PRECONDITION`). A node whose release is not
adjacent cannot receive a dedicated tenant's key either: the key-delivery
envelope announces the sender's release, and the receiver refuses a gap
before it decrypts anything (REST 409), so the sender gets the gap. A request
a node forwards to a replica or to the leader carries the forwarding node's
release inside its signed on-behalf assertion, and a node whose release is not
adjacent refuses it with the gap (REST 409, gRPC and QUIC
`FAILED_PRECONDITION`) instead of serving it. The QUIC API negotiates its frame
protocol through TLS ALPN from the list a release speaks (today
`qrdb-quic/3`); a client offering none of them is refused in the handshake
with TLS alert 120 (`no_application_protocol`, QUIC error `0x178`), and the
Go SDK reports that as a typed, non-retryable refusal. A node embedded through
the Go SDK that the release check refuses after it is built is quarantined:
it withdraws its advertisements, closes its Raft host, refuses every
data-plane call with the refusal (`Node.Refusal` returns it), and needs a
release that fits and a restart.

Release admission is checked against the system-shard membership it read and
rechecked immediately before the membership change is proposed, so a
concurrent addition, or a member restarted onto another release, between
admission and the proposal makes the add retry its admission once and be
refused. Concurrent additions through the leader are serialized from that
recheck to the change's commit, so of two additions from opposite sides of the
cluster's release (for example a 0.58 and a 0.60 node into an all-0.59
cluster) the later one is refused with the release gap (HTTP 409).
Concurrent additions from either side of the release, through any leader, and
a restart onto a non-adjacent release during an addition are refused with the
release gap (HTTP 409).

While the upgrade is under way the cluster is **mixed**: some nodes run the
old release (N) and some the new one (N+1). A mixed cluster serves every
transport (REST, gRPC, QUIC, MCP, Unix socket) on every node, and a write sent
to a follower is forwarded to the leader whichever release each of them runs:
an N+1 follower forwards to an N leader and an N follower to an N+1 leader, so
moving leadership during the upgrade (`qrdb admin member transfer-leadership`)
is safe. An operation that needs the new feature takes the old path, or is
refused as not yet active, until activation; nothing the N nodes cannot apply
is proposed. Tenant barriers keep working too: a raft-isolated tenant created
while the leader runs either release is served on every node under that node's
own key.

When every node advertises the feature, the cluster **activates** it, and
activation is permanent. **After activation, no node may be started or added on
an older release** -- neither an existing node rolled back nor a new one. A
release that knows about feature activation refuses to start with an error
naming the feature (`featuregate.UnsupportedFeatureError`: "the cluster has
activated feature ..., which this binary does not implement"); start the node
on the new release again and it rejoins with its data. The cluster also
refuses to add a replica on a node that does not advertise it (see below), but a release without feature activation can do
neither; roll forward instead.

A new node is added only once it advertises every feature the cluster uses.
Membership changes, scale-ups and rebalances that would place a replica on a
node that does not are refused with an error naming the node, the feature, and
the missing advertisement (`featuregate.UnsupportedReplicaError`; REST 409,
gRPC and QUIC `FAILED_PRECONDITION`). A `qrdbd` node advertises only once it is
running and a member; a node joining through member-side CSR join cannot do
that before it is added, so the signing member publishes a
short-lived (15-minute) advertisement on its behalf as part of the join,
naming the features the joiner's own binary claims. `qrdb admin member add`
then sees a live advertisement and admits it, the same as any other node. If
`member add` does not happen within that window the advertisement lapses;
run the join again to get a fresh one. An add attempted after the
advertisement lapsed is refused with `featuregate.UnannouncedCandidateError`
(REST 409, gRPC and QUIC `FAILED_PRECONDITION`) rather than admitted without a
release check. On a state machine without leases the joiner's record does
not expire, and the member removes it once it runs. From the Go SDK, a node can instead be
registered through dynamic membership over a client of the running cluster,
with its features in the registration published before the add.

Before activation, rolling a node back is safe. To stop an activation that is
waiting for a node you will not upgrade, run `qrdb cluster features withdraw
<feature>`; see [api.md](api.md#cluster-feature-withdrawal). A node stopped gracefully
withdraws its advertisement at once. After a crash its advertisement lapses
only when its lease expires, so **after a crash, wait out the lease TTL (10
seconds by default) before starting the node on an older release**.

### Bootstrap wire compatibility

The first frame of both the trust-anchor fetch and the CSR join exchange
carries a `version || suite` header, so one listener can serve the Noise NK and
the P-256 suites.

Every admitted, unsealed member runs the bootstrap **server**, serving both
the Noise NK and the P-256 suites, that a joining node's enrollment dials as a
**client**. Both halves are qrdb's own call into `go-truststrap`, so a bump to
`go-truststrap` that changes the wire format is a qrdb-to-qrdb compatibility
question, not a question about an external service. Two peers on different
`go-truststrap` bootstrap wires cannot complete a handshake, in either
direction: **a mixed-version cluster cannot enroll a new member
until every node that might advertise is on the same `go-truststrap` wire.**
This is independent of, and checked separately from, the replicated-command
feature-gating described above — a bootstrap wire mismatch fails before any
Raft log entry is involved. Finish rolling every node forward before adding
a new member if the release notes call out a bootstrap wire change.

## Troubleshooting

**A node refuses to start: "the cluster has activated feature ...".** The
cluster activated a feature this node's release does not implement. Install a
release that does; activation cannot be undone. A node embedded in an
application through the Go SDK that the release check refuses (an activated
feature it lacks, or a release gap to the cluster's members) is quarantined:
it withdraws its advertisements, closes its Raft host (it neither votes nor
replicates), and refuses every data-plane call with the refusal, which
`Node.Refusal` returns. Install a release that fits and restart it.

**Writes stall while reads keep working, and `slow raft WAL fsync` is
logged.** A follower's disk is slow to fsync its write-ahead log. The leader
keeps its leadership through the stall, so linearizable reads and admin
commands go on succeeding and no election is held; a write waits until a
quorum of nodes has its entry on disk. The warning names the WAL directory, and
`quicraft_logdb_fsync_latency_seconds` on `/metrics` shows how long each fsync
took. There is nothing to configure: look at the disk under that directory.

**Bootstrap fails at the quorum check.** Discovery did not find enough peers.
Check the method's inputs: the DNS SRV record, the multicast secret matching on
every node, or the token service. `static` has no such check.

**A node logs `still waiting for a Raft leader` with `server: shard 1: no raft
leader after ...`.** The system shard has not elected a leader yet, and the
node keeps waiting for as long as it runs: each node is unsealed on its own, so
a quorum can form long after this node is ready. `qrdbd` logs the message once
every 120 election timeouts: 15 seconds for a single-node daemon and 4 minutes
for a cluster on the default Raft tuning. The message names that budget and the
time spent, and says which of three things happened: the node could not be
asked, the host was too busy to poll it on time, or the shard really did not
elect. For a cluster, the usual cause is too few founders running or unsealed:
start and unseal a quorum of them. Stopping the daemon (SIGINT/SIGTERM) ends
the wait at once.

**A node refuses to start: `no node identity in Config.MemberIdentities`.** The
node was not given the identity of the replica the message names. Add it to
`raft.member_identities` — see
[Every node needs the other nodes' identities](#every-node-needs-the-other-nodes-identities).

**A node refuses to start: `member identity for local replica … is configured
as … but its certificate presents …`.** The entry for the node itself names a
different key than the certificate it was started with — usually a copy-paste
from another node, or a certificate reissued on a new key. Remove the local
entry or correct it.

**`member add` says there is no committed member identity for the replica.**
No member signed a certificate for a node at that address. Check that the
address is the one its join token was minted for. If the certificate was issued
out of band, print its identity with
`qrdbd node-identity --cert <its certificate>` and pass it with `--identity`.

**`member add` says the identity contradicts the committed identity.** The
cluster already committed a different key for that replica or host, or signed a
certificate for a different key at that address — usually a
copy-paste from another node, or a node reissued on a new key. Check the
certificate; a node on a new key must be removed and re-added.

**A join is refused because it contradicts the cluster's records.** The
replica ID or the key of the joining node is recorded for another node, or a
member with another key was added at its address. The signing member's log names
the record. Give the node a replica ID of its own, or remove the old member
first.

**Multicast finds nothing.** Every node needs the *same* operator-chosen
`discovery.multicast_secret`, and there is no default. A mismatch looks exactly like "no peers on the
network".

**A node refuses to start, or refuses a join: `refusing to write through a
symlink at ...`** (`*securefile.SymlinkRefusedError`, reachable with
`errors.As` through whichever caller wraps it --
`*clustertls.WriteError` for the CA material and role file, a
protocol-specific error for an enrollment key). The node's data directory (or
whichever path the cluster CA material, an enrollment key, or the role
file would be written to) is, or contains, a symlink — most commonly a
Kubernetes **Secret volume mount**: every file under a mounted Secret is
actually a symlink into a `..data/<timestamp>` directory the kubelet swaps
on rotation, not a plain file. qrdb writes `ca.pem`, `node-cert.pem`,
`node-key.pem`, `ca-key.pem` and its enrollment/role files into the data
directory, and refuses rather than silently replacing the kubelet's
symlink itself with a plain file, which severs that path from the
Secret's rotation from then on. Point `--data-dir` at a writable volume
(an `emptyDir` or a
`PersistentVolumeClaim`) instead of a Secret mount, or copy the Secret's
contents into one with an init container before qrdb starts. See
[engineering.md](engineering.md) for the write path this affects.

**Automatic removal did not happen.** Either dynamic membership is off (it is by
default), the local node is not the leader (reconfiguration is leader-only), or
the quorum guard refused because fewer registered members than a majority of
`--cluster-min-peers` remain. The last one is the guard working.

**A node came back and got added twice.** It did not — joins and leaves are
idempotent. The manager checks `IsMember` and skips both directions.

**Membership looks stale after a network partition heals.** On startup and after
a watch re-subscribe the manager reconciles against a full membership snapshot,
so both joins and leaves that happened while it was not watching converge. Give
it a few seconds.

**`WatchMembership` events lag.** It polls at a fixed interval by design, so it
works over unary-only transports. It is not a streaming feed.

**Rebalance execute failed some moves.** The result counts them and reports the
final imbalance, and names the phase each one failed in. A move that failed
before it added anything can be planned and run again. A shared
shard's move that failed at `catch-up`, `promote` or `remove-node` left a new
replica on the target: finish it by hand, see [When a move fails](#when-a-move-fails).

**A joining node refuses to start with "joining an existing cluster is
unavailable in this release".** An anchor-fetch method is configured
(`--bootstrap-noise-key`, `--bootstrap-p256-key`, `--bootstrap-spki-pin`,
`--bootstrap-dane-dns` or `--bootstrap-direct-url`) but neither join-transport
is: set `--bootstrap-join-addr` with `--bootstrap-join-key` or
`--bootstrap-join-p256-key`, or `--bootstrap-join-url`, with
`--bootstrap-join-token-file` or `--bootstrap-join-token-env`, to reach an
admitted member's join listener — or issue the node's certificate out of band
and start it with the explicit TLS file flags instead. See
[Adding a node](#adding-a-node-member-side-csr-join).

**A joining node reports that Noise NK is not FIPS 140-3 approved.** The daemon
is running in FIPS mode, where that method cannot be used. Configure
`--bootstrap-p256-key` (and `--bootstrap-join-p256-key` for the join),
`--bootstrap-spki-pin` (with `--bootstrap-addr`), `--bootstrap-dane-dns` or
`--bootstrap-direct-url` instead — see
[Forming a cluster](#in-fips-140-3-mode-use-the-p-256-bootstrap-suite).
The refusal happens before the node dials anything, so nothing was written.

**The node that generated the cluster CA is gone for good.** Point a new
node's `--bootstrap-addr` / `--bootstrap-join-url` (or the Noise
equivalents) at any OTHER admitted, unsealed member instead — every one of
them serves the identical trust anchor and signs CSRs from the same
replicated Key A, not only the node that happened to generate it. See
[Adding a node](#adding-a-node-member-side-csr-join).

**A FIPS first node logs no Noise public key.** That is correct there. It logs a
WARN naming FIPS, and a `p256_public_key` line instead; point joining nodes at
that key with `--bootstrap-p256-key`, or at `/v1/ca/bootstrap` with another
approved method. `noise-key.hex` is not written in FIPS mode, because it would
be a key produced by a primitive the deployment has declared it may not use;
`p256-key.hex` is written instead.

**Cluster verbs return "requires mode: raft".** The server is standalone.

**Member entries do not show up in `kv list`.** They live at
`__sys:cluster/members/{nodeID}`, inside the internal namespace, hidden from
user scans on purpose.
