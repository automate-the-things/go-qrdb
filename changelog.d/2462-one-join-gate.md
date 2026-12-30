Removed:

- **One gate decides whether a replica may join a Raft group (#2462).** That
  gate is `joinattest.Gate`, set with `node.WithJoinAttestation`, and every
  membership path asks it: adding a voter or an observer, promotion, scale-up,
  a shard move, founding a group and the placement reconciler. The two library
  gates beside it are removed with their verbs and options: package
  `pkg/replicajoin`; `cluster.JoinAttestationGate`, its configuration, verifier
  and error types; and `service.WithJoinAttestation`,
  `WithDatabaseJoinAttestation`, `WithRebalanceJoinAttestation` and
  `server.WithReconcilerJoinAttestation`. No server set them and no transport
  carried them. The Go SDK's `AdminService` loses `AddMemberAttested`,
  `IssueJoinNonce` and `PromoteMemberAttested`: set the join gate on the node
  and use `AddMember`, `AddObserverMember` and `PromoteMember`.
