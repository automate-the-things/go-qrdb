Added:

- **`make licence-check` holds every resolved dependency to `docs/licence-allowlist` (#2818).** It reads the licence of each Go module that a build or test of the repository's nine modules resolves, under any build tag, from the module's own source, and each npm package's from the TypeScript SDK's lock file. A licence off the list fails, as does one the check cannot identify and an exception no dependency needs. An exception names the dependency, its licence, whether it ships, where it is linked, why, and the owner ruling that approved it.
