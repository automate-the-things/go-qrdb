Added:

- **The rules by which a cluster repairs and grows its Raft groups (#3260).** From a state of the cluster they decide each group's next step: replace a lost replica, remove a voter whose node stayed silent once its replacement votes, add an observer on a spare node, promote one that has caught up, or change nothing and say what the group waits for. A step always leaves a majority that answers, a removal never takes a group below its desired size, and a group whose majority is lost is left to a person. Nothing uses the rules yet.
