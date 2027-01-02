# etcd status API

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-27
> Conflicts with this document are defects. Fix them here first.

## Endpoints

Two unary gRPC calls on a database's etcd listener. No REST, QUIC, MCP or qrdb gRPC endpoint serves them. The request fields are ignored.

| RPC | Permission |
|---|---|
| `etcdserverpb.Maintenance/Status` | `admin:status` |
| `etcdserverpb.Cluster/MemberList` | `admin:peers` |

## StatusResponse

| Field | Value |
|---|---|
| `header.member_id` | The answering node's replica ID in the serving group |
| `header.revision` | The revision `dbSize` was read at |
| `header.raft_term`, `raftTerm` | The group's current term |
| `header.cluster_id` | 0 |
| `version` | `3.5.13` |
| `dbSize`, `dbSizeInUse` | The bytes of the database's live keys and values. Both fields carry the same number. It is not disk usage: old revisions and storage overhead are not counted. |
| `leader` | The replica ID of the group's leader, or 0 when the node knows of none |
| `raftIndex`, `raftAppliedIndex` | The index of the last entry the node applied. Both fields carry the same number. |
| `isLearner` | Whether the answering replica is a non-voting observer |

No other field is set.

## MemberListResponse

The header carries the answering node's replica ID as `member_id`; its revision, term and cluster ID are 0. `members` lists every member of the serving group, in replica ID order:

| Field | Value |
|---|---|
| `ID` | The replica ID, comparable with `leader` in a `StatusResponse` |
| `name`, `peerURLs`, `clientURLs` | The member's Raft address, as `host:port` |

`clientURLs` is not the address of an etcd listener. `isLearner` is never set.

## Errors

| Status | Cause |
|---|---|
| `UNAVAILABLE`, `serving group not configured` | No Raft group serves the database: its store is on one node only, as a volume-isolated tenant's is |
| `UNAVAILABLE`, `serving group <id> is not held by this node` | The node has no replica of the group |
| `UNAVAILABLE`, `serving group <id>: <reason>` | The node could not read the group's state |
| `UNAVAILABLE`, `etcdserver: no leader` | `Status` only: the revision and the size are linearizable reads, and the group has no leader. A leader change, a timeout and a stopping node are `UNAVAILABLE` too, with etcd's own text. |
| `INTERNAL`, `status: <reason>` | `Status` only: the revision or the size could not be read for another reason |

Authentication, permission, sealed-database and dropped-database refusals are in [etcd-compatibility](../etcd-compatibility/api.md#errors).
