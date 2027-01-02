# Two sites: design

> **Status: NORMATIVE** for row [`async-replica`](../SPEC.md) · Scope: go-qrdb
> The order of the work is plan [2234](../plans/2234.md). What a running build offers is in [README.md](README.md).

A tenant's data lives in one cluster, the **writing site**. A second cluster, the **copy**, follows it and can take over. The project owner asked for the whole of it to be thought out (company ruling 2443). Parts 1 to 7 are row `async-replica`. Part 8 says how both sites can be active, in three rows of their own.

Words used here:

| Word | Meaning |
|---|---|
| Revision | The number a database gives to each commit. A transaction of many keys has one revision |
| Position | The last source revision the copy holds whole, with every one before it |
| Lag | How long the oldest change the copy lacks has been committed at the source |
| Epoch | The number of the reign of a writing site. A promote raises it |
| Right to write | A time-limited permission that the writing site renews |
| Shared revision | The last revision of a database that both sites hold after a takeover |
| Kept revision | A revision the old site took and the new one never had |
| Third site | A small node that holds no data and helps to decide who may write |

Rules that hold throughout:

- Inside a site nothing changes. Each site is a cluster of its own, with Raft as go-quicraft has it. No rule of Raft is changed, no Raft group spans the two sites in this design, and the copy is no member of the source's groups.
- The unit is the tenant. One replica covers every database of a tenant: one state, one promote. Another tenant's replica is not affected by anything here.
- The replica is the tenant's. An account of the tenant sets it up, promotes and ends it, or a principal the tenant delegated that to. The system side sees state, times and lag, and no content (company rulings 2332 and 2366).

## 1. What is copied, and how

### A database

1. The source gives an ordered stream of a database's changes, starting after a given revision. One message holds **one whole revision**, however many keys it has, and says so. A revision too large for one frame travels in parts and counts only when its last part has arrived.
2. The copy applies a revision and stores the new position **in the same commit**. It holds a revision whole or not at all, before and after a crash, and a promote keeps no part of a transaction.
3. Revisions are applied in order, with none left out. The copy knows from each message which revision came before it, and a gap ends the stream.
4. Applying a revision the copy already holds changes nothing.
5. The stream carries every kind of data a database holds: key-value, tables, collections, indexes, vectors, time series, logs, locks and leases. A kind it does not carry is refused with a typed error when the replica is created, never left out in silence.
6. Each database has a stream of its own, so a large one does not hold up a small one. No transaction spans two databases, so the databases of a tenant may stand at different moments. The status and a promote name the position of each.

Three things are not the same at the copy, and the client is told:

| What | At the copy |
|---|---|
| Revision numbers | The copy's own. It stores the source revision beside each. A watch position or a page cursor from the other site is refused after a takeover with a typed error that names where to start again |
| Leases | Copied with their length. They do not run out at the copy: an expiry at the source arrives as a delete. After a promote each starts again at its full length |
| Locks | Held locks are not taken over. After a promote each lock is free once the lease of its holder, started again at full length, has run out. A fencing token of the old reign is refused |

**Acceptance:** a transaction of many keys, cut at every message and at every crash point, is at the copy whole or not at all; a revision left out, sent twice or out of order never becomes the copy's state; a database with one value of each kind arrives with all of them.

### What else belongs to a tenant

| What | How it follows |
|---|---|
| Accounts, roles, groups, policies, settings | In the tenant's own store at the source, and copied as a database is, in order. Records that belong to a site stay: its seal, its keys, placement, the replica's own record |
| Revoked certificates, disabled accounts | The same. A promote names the moment up to which they are known. The tenant checks what was withdrawn after it |
| Audit trail | The source's trail arrives as a trail of its own, read-only, beside the copy's. The two are never mixed |
| Objects | The catalog records travel with the tenant's store. The bytes follow by go-objstore's replication, or lie on a backend both sites use. A record whose bytes have not arrived is readable, a read of the bytes is refused with a typed error, and the status counts them |
| Secrets and the tenant's data keys | Copied as content, over the link, and wrapped anew under the tenant's key at the other site. A value that was encrypted at the source can be read at the copy |
| Keys held in software by go-xkms | The same, in go-xkms's store |
| Keys held in hardware | **Not copied.** They cannot leave their chip. The status lists each key the copy lacks |
| The keys that seal a store | Never sent. Each site seals with keys of its own nodes |
| Volume pools, placement, backups and their schedule | The site's own. Not copied |
| Block volumes of a unit | Not go-qrdb's, and not copied by it. The layer that runs units says so in its status |

A tenant that uses a key in hardware chooses beforehand, and the user page shows each choice: a second key in the other site's hardware, with both public keys known to whoever checks signatures; data keys wrapped for both sites' keys; or a key service that both sites reach. A promote with a key missing is allowed, and names it.

**Acceptance:** after a takeover the tenant's accounts sign in with their roles, a secret and an encrypted value are read, an object is read, and the status before the takeover named each hardware key that the copy lacks.

## 2. The link

- The two clusters talk over the stack's own node link (row `quic-link`): QUIC with mutual TLS 1.3, no early data and no resumed session, the hybrid key exchange by default.
- **Both ends are attested nodes.** Each end shows its node certificate, and the verifier of row `attested-connection` is asked at the handshake and for as long as the connection stands. The tenant's replica record names the other cluster's trust anchor; no other cluster is accepted. A deployment without trusted computing may switch the check off; the status then says `not attested`.
- **Inside the link the tenant's own credential decides.** The copy reads with a credential of that tenant at the source which carries one right, `tenant_replica:read`, and nothing else. The source answers with that tenant's databases. The right is given by an account that holds the tenant's data itself (company ruling 2442). Taking the credential back ends the stream at once.
- The data ends in the tenant's own store at the copy and is sealed there under the tenant's key. It is in the clear only in the memory of the serving nodes of the two sites, while the tenant is open on both, as on any read. A node that only passes the connection on sees nothing of it.
- The system side of neither site can set up, read, redirect or promote a replica.
- Either side may dial, so a site behind address translation needs no open port.
- While the tenant is sealed at either site nothing is shipped. The status says `sealed`, where and since when.

The library's source over an etcd listener (`replica.EtcdSource`) stays as it is, for a program that ships from an etcd listener. A running server uses the node link.

**Acceptance:** a node of a cluster the record does not name, a node that has lost its standing, and a credential of another tenant are each refused; a capture of the link shows no content; the system administrator of either site is refused at every verb.

## 3. Lag

- **The bound.** `max_lag` is required and above zero. It is the deployment's recovery point as the tenant states it, and it is a report and an alarm: the source never waits for the copy.
- **How it is measured.** With each message, and at least once a second when nothing changes, the source sends its last revision and, for the oldest change not yet confirmed, how long ago it was committed by its own clock. The copy adds the time of a whole round trip. So the figure is an upper bound, and it does not depend on two clocks agreeing on the time of day.
- **States.** The status gives one for the tenant and one for each database:

| State | Meaning |
|---|---|
| `copying` | The first copy, or a new full copy, runs. Its progress is given |
| `current` | Within the bound |
| `behind` | Outside the bound, and the source answers |
| `unknown` | The source has not answered for longer than the bound. The last known position and the time since then are given. It is never reported as current |
| `sealed` | Sealed at a site |
| `needs a full copy` | The source no longer holds the changes the copy lacks |
| `stopped` | An error that a retry does not cure, with its reason |

- **Reads at the copy** are allowed for whoever may read the data. Each answer carries the source revision it stands at and how old it may be at most. It is never called up to date.
- **`max_read_age`** refuses a read at the copy that may be older, with a typed error that gives the age. It is off by default, is set for the tenant, and one request may ask for a stricter one. With the source silent the age grows with the time of the silence, so `unknown` never passes as fresh.

**Acceptance:** the reported lag is never below the true one, with a clock at either site wrong by an hour; with the source cut off the state is `unknown` within the bound; a read past `max_read_age` is refused on every transport.

## 4. A slow link and a broken link

The writing site never waits for the copy, in any of these cases.

| Case | The writing site | The copy | Afterwards |
|---|---|---|---|
| **Slow link**: less room than the tenant writes | Keeps the changes in its history. The state is `behind`, with the rate and, where it falls further behind, when the history will run out | Applies what arrives, whole and in order | It catches up when there is room. Several revisions may be applied in one commit |
| **Short cut**: the link returns within the history kept | Holds its history. Whether it may go on writing is part 6 | Reports `unknown` and serves reads by the rule of part 3 | The copy asks for the revision after its position. No gap, no second copy |
| **Long cut**: the copy is away longer than the history is kept | Says days ahead when that will be. Then it lets the history go, and records that | Keeps its last whole state, can still be promoted from it, and reports `needs a full copy` | A full copy |
| **Frames lost, sent twice or out of order** | Nothing | QUIC repairs a stream. A message that does not follow the last revision ends the stream | It is opened again from the position |
| **A new leader, or a restart, at the source** | Any member with the database serves the stream from its history | Opens it again with waiting times that grow, up to 30 seconds | From the position |
| **The copy's shipping member stops** | Nothing | Another member of the copy takes over the lock and starts at the stored position | From the position |
| **The copy's disk is full, or an apply fails** | Nothing | Stops at the last whole revision, `stopped`, with the reason | Goes on by itself when the cause is gone |
| **The tenant is sealed at one site** | Writes on if it is open there, within part 6 | Nothing is shipped, `sealed` | From the position, at the next opening |

**How long the source keeps history.** For each copy the source holds the changes after the copy's position. A compaction by the database's policy stops there. The limits are `hold_history` (72 hours by default) and `hold_history_size` (a tenth of the tenant's storage quota by default; a stated size where there is none). At the first limit reached the policy goes on, so a copy that never returns cannot fill the source. The status warns at half of each. An explicit compaction past the copy's position is refused with a typed error that names the copy, and is done when the caller says so.

**A full copy.** The database is read once, in pages, at one revision, and the stream goes on from the next revision. It is written **beside** the state the copy has, and takes its place when it is whole, so the copy can be promoted from the older state all the while; where there is no room for both, the tenant is asked, since there is then no copy until it is done. An interrupted full copy goes on at the page it had reached while its revision is still in the source's history. Its cost is stated before it starts: the size of the databases, once over the link; about that size divided by the room on the link in time; and the same size again on the copy's disk until the switch. `max_rate` limits what a replica takes of the link.

**Acceptance:** each row of the table is a test, and after each the copy holds exactly what the source holds at the same revision.

## 5. Taking over

### Planned: nothing is lost

One verb, `switch`, started at either site while both answer:

1. The writing site stops taking the tenant's writes. A client gets a typed error that says to try again.
2. It names the last revision of each database.
3. The copy applies up to it and says so.
4. The writing site gives up its right to write for good and records the new epoch.
5. The copy raises the epoch in every database and takes writes when all are raised.
6. The roles turn: the old site follows the new one at once. It holds the same state, so it needs no full copy.

Before step 4 either side may give up, and the writing site goes on under its old epoch by itself after `switch_timeout` (30 seconds by default). From step 4 on it never writes under the old epoch again, and the copy finishes the takeover once it has that message, link or no link. Without the message it waits for the old right to run out, as in an unplanned takeover. The verb is refused while the copy is not `current`. The pause in writing is the lag plus a few round trips, and is reported.

### Unplanned: the site is gone

`promote` at the copy, by the tenant or by the principal it delegated that to. go-qrdb never decides by itself to promote. Before it acts, the verb answers with:

- the position of each database, and when the source was last heard;
- **what can be lost, as a bound:** every write the old site acknowledged after that position. With the stop of part 6 on, that is no more than the writes of the last known lag, plus the time the old site could still write after it was last heard. With the stop off there is no bound, and the answer says so;
- the moment up to which withdrawn accounts and certificates are known;
- the hardware keys and the object bytes the copy lacks;
- how long the promote has to wait until the old site's right to write has run out.

The tenant confirms, giving the epoch it was shown. The promote then waits, raises the epoch in every database, and opens the tenant for writes when all are raised. A promote that stopped half way is finished by calling it again. The attempt is in the audit trail before anything changes, and the result after it, with the position of each database.

**Acceptance:** a planned switch under load loses no acknowledged write, also when either site or the link fails at each step; after an unplanned promote the acknowledged writes that are missing are within the bound that was shown.

## 6. The stop of the old site

Two mechanisms, for two situations.

### It has heard of the takeover: the epoch

The epoch is a reserved key in each of the tenant's databases. The server puts the condition "the epoch is the one this site serves under" on **every write it proposes** for a tenant with a replica, and the condition is checked in the same replicated step as the write (row `fenced-writes`). No request states it and no client can leave it out. So the old site is refused on every path, from the moment it learns the new epoch:

- key-value, transaction, batch, table, collection, index, vector, time series, log, lock and lease writes;
- every transport, and the listeners for etcd, PostgreSQL and MySQL clients;
- the save of an object's catalog record;
- the lease of a volume, which is taken and renewed by such a write. A volume whose lease is lost stops taking writes;
- the claim a layer above writes before it starts a unit.

### It has not heard: the right to write runs out

A site that is cut off cannot know of the takeover. Each tenant has a setting, `on_cut_off` (the project owner's agreement, company ruling 2443):

| Value | What the writing site does when nobody renews its right |
|---|---|
| `stop` (the default) | It stops taking the tenant's writes after `stop_after` (60 seconds by default). Reads go on |
| `continue` | It goes on writing until it hears of a new epoch. Both sites can then write at one time, and what the old one wrote is part 7. The status and the takeover say so |

With `stop`:

1. The writing site asks for its right to be renewed every third of `stop_after`. It counts the time from the moment it **sent** the request, on a clock that only runs forward. Whoever renews counts from the moment it **answered**, and adds a margin for clocks that run at different speeds, the one that go-quicraft's lease reads use. So the right ends at the writing site before it ends for anyone else.
2. Every node that leads a group of the tenant holds a right of its own. A node that starts to lead takes no write before it has one.
3. The right is checked before a write is proposed and again before it is acknowledged. A write is never acknowledged after the right has run out. One that was under way at that moment ends with the error that says its outcome is not known.
4. Who has renewed the right keeps in its own store the highest epoch it has agreed to. It never renews for a lower one. After a restart it counts as if it had renewed at that moment.
5. A promote waits until the last right given has run out. It cannot be made to skip that. A planned switch need not wait, since the right was given back.

### Two sites, and a third

- **Two sites:** the copy alone renews. When only the link between them fails, or only the copy, the writing site stops after `stop_after`, until the link or the copy is back, the copy is promoted, or the tenant gives the copy up. Giving it up is a verb at the writing site; it is audited, ends the replica, and is refused while the copy may have been promoted, unless the tenant states that it was not.
- **With a third site:** each of the three has a vote for a tenant: the writing site, the copy and the third. A right needs two of them, and so does a new epoch. So the writing site goes on when the link to the copy, the copy, or the third site fails, any one of them. A promote needs the third site's vote, or the writing site's in a planned switch. Of any two majorities one voter is in both, and that one remembers the last right it gave.
- The third site holds the tenant's identifier, the epoch, who has the right and until when. It holds no content and no key. It is a `qrdbd` that offers nothing else, reached over the same link. One can serve many tenants, and either site's provider, or neither, may run it.
- This is a lease with a counter beside the two clusters. It is no Raft group, and it changes nothing inside one.

**Acceptance:** with `stop`, at no moment are writes of both sites acknowledged, over cuts, restarts, a change of leader and clocks that run up to the margin apart; the old site refuses each write path of the list above, before and after it hears of the new epoch; with a third site any one of the three may fail and the tenant writes on.

## 7. The old site comes back

1. It hears the higher epoch, from the new writing site or the third site. It stops writing for the tenant under any setting, and says whose epoch it is.
2. It finds the last revision of its own that the new site holds; the new site's takeover record names it for each database.
3. **It has no later writes:** it becomes the copy at once and asks for the changes since the takeover.
4. **It has later writes:** it keeps them (see below). Then it goes back to the shared revision, by taking the new site's value of every key it changed since, and follows from there. Where its history does not reach back so far, it takes a full copy.
5. The tenant can switch back at any time after that, by the planned switch. Nothing switches back by itself.

### What becomes of its writes

They are **merged by a strategy**, and where a strategy cannot settle a write the tenant acts (the project owner's decision, company ruling 2455). The details below are decided here (company ruling 2306).

**First they are kept.** Before the old site goes back to the shared revision it stores each revision the new site never had: as a whole, in order, in the tenant's own store, under its seal, with the account, the time, and each key with its value before and after. They count against the tenant's storage, and the status names their number and size. The old site then follows the new one at once. It waits neither for the merge nor for the tenant.

**Then the writing site merges them,** over the link, in their order:

1. **The unit is a whole revision.** A transaction is merged whole or not at all.
2. **The base is the shared revision.** A key is in conflict when the writing site has changed it since. A change the merge itself made does not count.
3. **A revision with no key in conflict** is applied at the writing site as one new write.
4. **Where every key of a revision is in conflict,** the strategy set for the data decides.
5. **What a strategy cannot settle is listed for the tenant:** a revision with only some of its keys in conflict, one whose keys have different strategies, one that breaks a rule of the data (a unique value that is taken, a schema, a quota), one whose account no longer has the right, and one that changes a key of an earlier revision that was listed.

A merged write passes every check of an ordinary one. It is applied only if its first account still has the right for it at the writing site, and it is audited as a merge, with that account, the first time and the site it comes from. Each kept revision is applied at most once: the record that it was applied is in the same commit. A merge that is interrupted goes on where it stopped, after another takeover too.

**The strategies.** The setting is `merge`, in the tenant's replica record: one value for the tenant, and others for a database or a collection it names. The narrowest counts.

| Value | Where both sites changed the same keys |
|---|---|
| `new-site` (the default) | The writing site's value stands |
| `old-site` | The old site's value is applied |
| `later-write` | The later of the two writes stands, by a clock that orders the writes of two sites. That clock comes with row `two-site-writes`; until it is there the value is refused with a typed error |
| `keep-both` | Both are kept. Only for a log database, where the old site's entries are appended after the writing site's as new entries that name their site, epoch and first number. Refused with a typed error for any other data |
| `off` | Nothing is applied by itself. Every kept revision is listed, those with no conflict too |

- A time-series point is a key by its metric, tags and timestamp, so two points are in conflict only where all three are the same.
- The value that a strategy passes over is never dropped: it is listed with the one that stands.
- A change of the setting counts for what is not merged yet.

**The list is the tenant's.** An account that may read the data (`tenant_replica:set_aside`) lists the entries, each with its reason, its time, its first account and both values. It exports them, applies one as it is or with a changed value, as a new write of its own under its own rights, and clears them. An entry stays until the tenant clears it.

**Security records follow fixed rules** and no strategy, because a lost withdrawal cannot be merged back:

| Record | Rule |
|---|---|
| A withdrawal: an account disabled or deleted, a role or membership taken away, a certificate or credential revoked, a policy made stricter by a refusal | In effect if either site made it. One made at the old site is applied at the writing site first, before any other revision |
| Audit records | Those of both sites are kept as two trails, each marked with its site and epoch |
| Locks and leases of the old epoch | Void |
| Every other change of an account, role, key, certificate, policy or secret | Listed, and never offered for applying as it is. The tenant does the act anew at the writing site |

A merge never gives a right, a key or a certificate by itself.

**Where the history does not reach back** to the shared revision at the old site, its own writes cannot be told apart one by one. Nothing of that database is merged. Its old state is kept beside the full copy for the tenant to export, where there is room, and otherwise the tenant is asked first, as in part 4.

**Acceptance:** after a takeover with unshipped writes the old site rejoins and both sites hold the same state. Every kept revision is then merged once or in the list, with its reason; none is in both and none is missing. For each strategy, a conflict ends with the value it names, and the other value is in the list. A transaction is never merged in part. A revision of an account that was disabled at either site is not applied. An account disabled at the old site alone is disabled at the writing site. With `off` the writing site is unchanged until the tenant acts.

## 8. Both sites active

Three forms, by the project owner's decision (company ruling 2456). Parts 1 to 7 hold for each of them, but where a form says otherwise.

**Where Raft runs, and where it does not.** In parts 1 to 7, and in the first form below, no Raft group and no gossip runs between the sites. Each site is a cluster of its own, and the link carries changes that are already committed, in order. A slow or broken link makes the copy fall behind. It moves no leader and no member, and it promotes nothing. Raft crosses the long link in the second form only.

**Why not gossip.** Gossip spreads what a node has heard, with no order and no agreement. Two nodes can hold different answers for a while, and nobody knows when that ends. A transaction, a unique value, a lock and a withdrawal that is certainly in effect each need one order, so gossip cannot carry them; it could serve the third form only. Membership does not use it either: a member is admitted by its certificate and evidence, through a committed change.

| | One writing site for each database | One cluster over three sites | Writing the same data at both sites |
|---|---|---|---|
| **What it is** | Both sites serve reads. A write that reaches the other site is passed on to the writing one. Site A can write for some tenants and site B for others | One Raft cluster with members at three sites, one of which may be small. Every write is on a majority | Each site takes writes, and a rule settles conflicts afterwards |
| **Conflicts** | None can arise | None can arise | Settled by the merge strategies of part 7. One of two writes is passed over and listed, or both are kept |
| **Lost in a failure** | What part 5 states | Nothing acknowledged, whatever the link does. The takeover is automatic. A bad link can cost a change of leader and a pause of writes for seconds; it cannot change the membership | Nothing is dropped by a site. A strategy may pass over a value |
| **What it costs a write** | A round trip, for a write that is passed on | A round trip between sites, for every write | Nothing |
| **While the link is down** | The other site reads and cannot write | The side with a majority goes on | Both go on |
| **What go-qrdb needs** | Plan [3902](../plans/3902.md): passing a request on between clusters, with the caller's rights judged at the writing site, and a typed refusal when it cannot be reached | Plan [3903](../plans/3903.md): placement by site (row `serving-set-placement`), reads from the near member, times that follow the link | Plan [3904](../plans/3904.md): the merge of part 7, running all the time and in both directions, a clock that orders writes of two sites, and a trace of deletes |
| **What go-quicraft needs** | Nothing | It has: PreVote, on by default; CheckQuorum, always on; election and heartbeat times as settings of each group, 2 seconds and 200 milliseconds by default; a witness, a voting member without data, for a small third site; heartbeats on a stream of their own; membership that changes only by an explicit, committed change, one member at a time. It gets: times stated for a long link, and tests over a long, slow and lossy one (row `consensus-fault-evidence`). All of it is within the Raft thesis | Nothing |
| **What it cannot do** | Write at the other site during a cut | Work with two sites only, or write as fast as one site | Keep a rule over several keys, a unique value, a counter without a rule for counters, or a lock. It is no choice for accounts, roles, keys, certificates, policies, locks and audit records: a lost withdrawal cannot be merged back |

They are built in this order, each a row of its own:

1. **One writing site for each database, next:** row `site-write-forwarding`, plan [3902](../plans/3902.md). A tenant's databases have one writing site together. A write that reaches the other site is passed on while the link is up, when the tenant has switched that on. The caller is authenticated where it arrives, and its account and rights are read and judged at the writing site. When the writing site cannot be reached the write is refused with a typed error, and nothing is stored or queued.
2. **One cluster over three sites, as a choice** for whoever has three: row `cluster-over-sites`, plan [3903](../plans/3903.md). Placement by site is a spread key of row `serving-set-placement`; no site holds a majority of a group's voters; a read can be served by the near member; the third site can be small and hold no data; the times are sized to the links. Nothing in go-quicraft's protocol changes.
3. **Writing at both sites, after the merge of part 7,** and only for data a tenant marks for it: row `two-site-writes`, plan [3904](../plans/3904.md). Never for account, role, key, certificate, policy, lock or audit records, and not for data with a unique value or for a transaction over several entries. It brings the clock that orders the writes of two sites.

A tenant can use the first and the third together: marked data is written at both sites, everything else at one.

**Acceptance:** with the first form a write made at either site is at the writing site once or refused, under the rights the account has there, and its caller reads it back at the site where it made it. With the second, each of three sites fails in turn and no acknowledged write is lost, over a link that is slow and loses packets, with no change of membership. With the third, both sites hold the same state once the link is back, whatever each wrote during the cut, and every value that was passed over is listed for the tenant.

## 9. What an assessor gets

For PCI DSS, HIPAA and FedRAMP. The deployment states numbers, the product measures them, and a test proves each claim. That a deployment meets a standard is the assessor's finding.

| Question | What there is | What proves it |
|---|---|---|
| Recovery point: how much can be lost | `max_lag`, with the measured lag and its history; the bound shown at a takeover. A planned switch loses nothing | The tests of parts 3 and 5. An exercise at the deployment: a planned switch, with its report |
| Recovery time: how long until writes go on | The wait for the old right, at most `stop_after` and its margin, and the time of the promote, both reported. The time a person needs to decide is the deployment's | The same exercise |
| Is data encrypted on the way | One hop between the sites: mutual TLS 1.3 between attested nodes, the key exchange named in the status. No hop in the clear | A capture in the tests of part 2; the status |
| Is it encrypted at rest at both sites | Sealed under the tenant's key at each site. No sealing key travels | A search of both sites' disks for a known value |
| Who can read it | Accounts of the tenant with data rights, at both sites alike. The system side: state and lag only | The refusals tested in part 2 |
| Can both sites write at once | Not with `stop`. With `continue` they can, and the status says so. Data that a tenant marked for it is written at both, and the status names it | The tests of parts 6 and 8 |
| What was withdrawn just before the failure | The takeover names the moment up to which it is known | The promote's audit record |
| Who did what | Create, change, switch, promote, give up, merge, apply and clear are audited at the site where they are done | The audit trail of either site |

## 10. Tests

Two clusters of three nodes, and a third site, with a link in between that a test can cut in either direction, slow down, reorder and delay. A writer records what was acknowledged, and at the end every acknowledged write is accounted for: at the writing site, in the shown loss, merged, or in the tenant's list.

| Test | Proves |
|---|---|
| Link cut for less, and for more, than the history kept | Part 4: no gap; a full copy that leaves the old state usable |
| Link slowed below the write rate, then freed | Parts 3 and 4: the lag is told, and the copy catches up |
| Messages lost, sent twice and out of order; transactions of many keys | Part 1: whole revisions, in order |
| A crash of either side at every step of an apply, a full copy, a switch and a promote | Parts 1, 4 and 5 |
| Promote under lag | Part 5: what is missing is within the bound shown, and no transaction is in part |
| The old site writes on every path while it is cut off, and after it is back | Part 6, with `stop` and with `continue` |
| A new leader at the old site while it is cut off; clocks that run apart up to the margin | Part 6: never two writers |
| Each of three sites fails in turn | Part 6: the tenant writes on |
| The old site returns with and without writes of its own; each strategy with and without a conflict, a transaction in conflict in part, a unique value that is taken, a merge cut off half way | Part 7 |
| Accounts, roles, keys, certificates and policies changed at both sites | Part 7: no right comes back and none is given |
| A tenant sealed at either site, before, during and after | Parts 2 and 4 |
| Two tenants with replicas in opposite directions | Nothing of one touches the other |
| A full copy of a large database while it is written to | Part 4: one revision, and the cost that was stated |
