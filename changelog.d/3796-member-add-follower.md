Fixed:

- **A member add sent to a follower reaches the leader (#3796).** A node that
  does not lead the shard forwards the add at once. It used to check the new
  member and claim its release first; when that took longer than the request
  allowed, the add failed with a timeout and the leader never saw it.
