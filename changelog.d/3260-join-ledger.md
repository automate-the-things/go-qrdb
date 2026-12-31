Added:

- **A joined node is added without its identity (#3260).** A member that signs
  a node's certificate, on a join token or an approval, records the node's
  replica number, its address and the key it signed for. `member add` takes the
  identity from that record, so such a node needs no `--identity`. With
  `--identity` it works as before, and an identity that contradicts the record
  is refused.
- **A joining node learns the members' identities with its certificate
  (#3260).** The reply to its request names the committed members of the system
  shard, so the node starts without `raft.member_identities`.
