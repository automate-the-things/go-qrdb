Changed:

- **Every green push to main is released as the next alpha (#2815).** Once CI passes on a push to `main`, `release-on-push.yml` tags the commit with the next PATCH `-alpha` version and its lockstep module tags, then dispatches the Release workflow on that tag, which publishes the pre-release: binaries, checksums and the container image `ghcr.io/<repository owner>/go-qrdb:<version>`. A commit that already carries a `v*` tag is not tagged again, and no tag is ever moved.
