Added:

- **An embedding layer records the nodes it admits itself (#3260).** A layer
  that verifies a joining node and issues its certificate calls
  `Node.RecordNodeAdmission` with a `NodeAdmissionRecord`: the node's replica
  number, its Raft address, its member identity and the end of its certificate.
  `member add` then takes the identity from that record. A record that
  contradicts an earlier one or the committed membership is refused.
