# Serving-set placement

> **Status: NORMATIVE** · Scope: go-qrdb · Last verified: 2026-12-10
> Conflicts with this document are defects. Fix them here first.

## What is built

The text below is the requirement; the SPEC row serving-set-placement is in progress.

- **Built:** the signed policy record, set and read on every transport and with `qrdb tenant placement set <tenant-id> --policy-file policy.json --key key.pem` and `qrdb tenant placement get <tenant-id>`; a policy given with the tenant's create; signature, algorithm and epoch checks; the refusal of a named set with too few cluster nodes (`TooFewNodesError`); the evaluator that returns `NodeRefusedError`; and the policy and seam re-exports in `sdk/go`.
- **Not built:** no create, scale, rebalance or reconciler path calls the evaluator, so placement does not yet follow a stored policy, and a policy change moves no replicas. Trusted domains and the SNI relay are not built.
- **System-tenant record today:** the tenant record every node replicates also carries more than the list below names, including the tenant's description and metadata.

## Scope

A tenant's serving set is the set of nodes that hold its Raft groups. The tenant signs a placement policy, either a named node set or a selector over attested node attributes with spread keys, and go-qrdb places the tenant's home group and every database group only on nodes the policy admits. It lets a tenant keep its data, its etcd-enabled databases included, on its own nodes, and lets a deployment spread a tenant's groups over chosen operators, sites, hardware classes or jurisdictions.

go-qrdb owns the policy record, the placement check and two seams; it appraises nothing itself. `NodeAttributeSource` supplies a node's attributes (attested class and level from a verifier, operator, site and jurisdiction from the enrolment record); the node never writes its own. `NodeAdmission` says whether a node may be in a tenant's set now. go-xkms fills both.

A node of the same cluster outside a tenant's serving set still holds the closed system-tenant list for that tenant (id, display name, isolation type, plan and usage counters, placement, public CA certificate, and the tenant's trusted domains, each a name, the tenant id and whether it is suspended) and sees the tenant's name in the SNI of connections it relays. A deployment that must disclose none of that to other nodes runs the tenant on a cluster of its own.

## Acceptance

Every Raft group of a tenant, its home group included, has replicas only on nodes the tenant's signed placement policy admits: a named node set, or a selector over attested node attributes with spread keys. Create, scale, both rebalance paths and the reconciler refuse any other node with a typed error. Node attributes are written only through the injected `NodeAttributeSource` seam, never by the node, and a node is in a serving set only while the injected `NodeAdmission` seam admits it. A refused node gets no replica, no init-statement delivery, no sealed blob and no passphrase verifier, and an owner-sealed blob is never shipped for a tenant whose policy requires attestation. A node of the same cluster outside the set holds, for that tenant, only the closed system-tenant list: the tenant's id and display name, isolation type, plan and usage counters, placement and public CA certificate, and it sees the tenant's name in the SNI of connections it relays; it holds no replica, no tenant key and no other tenant record. The policy's signature scheme is an identified parameter carried in the policy record, inside what is signed, per the cryptographic agility contract (go-xkms `docs/crypto-agility/engineering.md`); a scheme outside the cluster's policy is refused. A policy change moves replicas one member at a time with the group never below quorum. The policy and both seams are re-exported in `sdk/go` in the same change. Seams: go-xkms fills `NodeAttributeSource` (attested attributes) and `NodeAdmission` (admission on appraisal); consumers are go-quicbaas tenant control nodes and go-trusted-platform peer-to-peer cells.
