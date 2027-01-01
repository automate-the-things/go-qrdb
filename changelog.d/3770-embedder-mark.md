Added:

- **An embedding layer says which nodes it admits are the system tenant's own
  (#3770).** `node.NodeAdmissionRecord` has a field `SystemNode`, which
  `RecordNodeAdmission` records in the join ledger. A record without it makes no
  system node. Setting it needs `admin:system_node` in the call's context on a
  node with authentication, and the cluster feature `system-node-record`; the
  act is audited as `cluster.system_node.admission`. A second record with
  another value is refused, except that the renewal of a member may leave the
  field out and keeps what is recorded.
- **Go API:** `service.RecordNodeAdmission` and
  `clusterenroll.MemberLedger.RecordAdmission` take a further `systemNode bool`.
