# Clustering — Ephemeral Replica Join

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-23
> Conflicts with this document are defects. Fix them here first.

An ephemeral replica is one whose local disk is not trusted. It should join a
Raft group only after its node has been attested, and it should take its state
from the group, never from an old copy of its data directory.

Two separate pieces exist for this. Neither is a complete feature of the
`qrdbd` server.

| Piece | Where it can be used |
|---|---|
| Join attestation: ask a verifier about a node before adding its replica | Go programs that embed a node with `sdk/go/node` |
| Rejoin from the group: discard local state, then join again | Go library function only |

## What `qrdbd` does today

`qrdbd` does not check attestation when a replica is added. It has no flag, no
configuration key and no CLI verb for it. It also does not discard a data
directory on its own before a restart.

Adding a replica to a `qrdbd` cluster works as described in
[user.md](user.md). The other admission checks still apply.

## Join attestation in an embedded node

qrdb supplies the check, not the verifier. Your program supplies a
`sdk.JoinAttestationVerifier`, which inspects the attestation of a node and
returns a verdict. qrdb does not read the evidence itself.

```go
import (
	"context"
	"time"

	sdk "github.com/jeremyhahn/go-qrdb/sdk/go"
	"github.com/jeremyhahn/go-qrdb/sdk/go/node"
)

type verifier struct{}

func (verifier) VerifyJoin(ctx context.Context, c sdk.JoinCandidate) (*sdk.JoinAttestation, error) {
	// Look up and check the evidence of the node at c.RaftAddr here.
	// Return an error when no decision is possible.
	return &sdk.JoinAttestation{
		RaftAddr: c.RaftAddr,
		Passed:   false,
		Reason:   "no evidence for this node",
	}, nil
}

func joinOption() (node.NodeOption, error) {
	gate, err := sdk.NewJoinAttestationGate(verifier{}, 5*time.Minute,
		sdk.WithJoinAttestationTimeout(5*time.Second))
	if err != nil {
		return nil, err
	}
	return node.WithJoinAttestation(gate), nil
}
```

Pass the option to `node.NewClusteredNode`. A node with no Raft transport adds
no replica of another node, so it asks nothing.

`NewJoinAttestationGate` takes the verifier and the maximum age of the
evidence. It refuses a nil verifier, a maximum age that is not positive and a
timeout that is not positive. The default timeout for one verifier call is
10 seconds.

### Which operations ask

The node that handles the request asks its own gate. Install the gate on every
node of the cluster. These operations ask it before they propose the change:

- adding a voter (`qrdb admin member add`);
- adding an observer (`qrdb admin member add-observer`);
- adding a replica to a dedicated tenant group: at creation, at scale-up and
  when a rebalance moves a replica to another node.

The scheduler that places a dedicated tenant group asks it too, and leaves out
every node the gate refuses. The verifier can therefore be asked about a node
more than once, and about nodes that get no replica. It must return when its
context ends: the timeout does not stop a verifier that ignores the context.

The check runs when a replica is added. It does not run when a member restarts.

### When a join is refused

The gate admits a replica only on a passing verdict about that node, with
evidence that is recent enough. It refuses when:

| Cause | Text in the error |
|---|---|
| The verifier returned an error or did not answer in time | `attestation could not be verified` |
| The verifier returned no verdict | `verifier returned no verdict` |
| The verdict is about another Raft address | `evidence belongs to "<address>", not the candidate` |
| The verdict did not pass | `attestation failed: <reason>` |
| `CollectedAt` is not set | `evidence has no collection time` |
| `CollectedAt` is in the future | `evidence collected in the future (<time>)` |
| The evidence is older than the maximum age | `evidence is <age> old, more than the <maximum> allowed` |
| The candidate has no Raft address | `candidate has no Raft address` |

The full message starts with
`joinattest: replica join of shard <id> on "<address>" refused:`. In Go, match
it with `errors.Is(err, sdk.ErrJoinAttestationRefused)`, or read the candidate
and the reason from `*sdk.JoinAttestationRefusedError`.

A refused join adds nothing to the group. Correct the cause and add the replica
again.

## Rejoin from the group

`cluster.RejoinFromGroup` in `pkg/cluster` is for a program that runs its own
Raft host. No qrdb server, SDK node or CLI verb calls it. In order, it:

1. stops the group's replica on this host;
2. removes the local Raft data of every replica ID named in `discard`;
3. calls your function to clear the application's own store for the group;
4. starts the new replica in join mode, so its state comes from the group.

Before the call, the group must have admitted the new replica:

- Remove the old replica ID from the group, then add a **new** replica ID. A
  replica that came back empty under its old ID could vote twice in one term.
- Use a new node key. Removing the old replica also bars its node identity from
  the group.
- Put the identity of at least one other member in `cfg.MemberIdentities`. The
  joining replica takes its first snapshot from such a member.

The function checks its arguments before it changes the host:

| Error | Cause |
|---|---|
| `ErrRejoinNothingDiscarded` | `discard` is empty |
| `ErrRejoinSameReplicaID` | `discard` names the new replica ID |
| `ErrRejoinNoMemberIdentities` | no member identities were given |
| `ErrRejoinSelfOnlyIdentities` | the identities name no other surviving member |
| `ErrRejoinNoAppStoreClear` | no function to clear the application store |
| `ErrRejoinRunningNotDiscarded` | the host runs a replica that `discard` does not name |
| `ErrRejoinNeedsAdmission` | the new replica has a record on disk but is not running |

A configuration that the Raft library refuses is also refused before anything
is discarded. A call made again while the new replica is running returns `nil`
and changes nothing. If a later step fails, the function stops there and
returns the error; data already discarded is not restored.

## The nonce-based gate in the libraries

`pkg/cluster` also has a second, stricter gate, `cluster.JoinAttestationGate`.
The leader issues a nonce for one group and one replica, and the joining
replica's evidence must cover it. `service.WithJoinAttestation` sets this gate
on an `AdminService`. No server or SDK node sets it, and no API route carries
its nonce or its attestation.

Do not confuse it with `sdk.JoinAttestationGate`, described above. That one
issues no nonce: freshness rests on the `CollectedAt` time your verifier
reports.

## See also

- [user.md](user.md) — adding, promoting and removing members
- [cli.md](cli.md) — the `qrdb admin member` verbs
- [architecture.md](architecture.md) — how a cluster is built
