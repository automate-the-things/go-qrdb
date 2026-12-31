Changed:

- **CI: a merge group runs on GitHub-hosted runners whatever `CI_RUNNER_POOL` says, and Preflight of a pull request can run on a self-hosted unit.** The runner selection answers for `merge_group` before it reads `CI_RUNNER_POOL`, and no longer reads `CI_QUEUE_RUNNER_LABEL`. Under `CI_RUNNER_POOL=balanced` with `CI_LIGHT_RUNNER` set to `light`, `bigdisk` or `bigdisk-docker`, Preflight takes that self-hosted unit for the first attempt of a same-repository pull request's run; every other run, and every run while the variable is unset, stays on `ubuntu-latest`.
