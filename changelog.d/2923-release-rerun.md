Fixed:

- **A release tag whose dispatch failed is picked up again (#2923).** `release-on-push.yml` retries a failed dispatch of the Release workflow, and fails when the tag it pushed has neither a release nor a dispatched run. Re-running it dispatches that same tag; before, the re-run found the tag, did nothing and turned green. A hand tag, and a tag with a release or a Release run under way, are still left alone.
