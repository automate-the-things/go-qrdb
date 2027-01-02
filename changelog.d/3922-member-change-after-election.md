Fixed:

- **Scaling or moving a replica right after an election is no longer refused by the leader itself (#3922).** For a moment after it is elected, a node already names itself the leader of a group and still refuses a change to the group as "not leader". Adding a replica, removing one and handing leadership over now ask once more when that happens. A refusal from a node that does not lead is returned at once, as before.
