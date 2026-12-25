Added:

- **Cluster proof fault `kill-leader` (#2209).** Each window asks the cluster which node leads, kills that node's server process with SIGKILL, and restarts it on heal (and unseals it under a sealed `PROOF_SEAL`). It needs at least three nodes and runs only when `PROOF_NEMESIS` names it: an unset `PROOF_NEMESIS` draws from the same faults as before.
