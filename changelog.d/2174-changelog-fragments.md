Changed:

- **Changelog entries are fragments (#2174).** A pull request now adds its entry as `changelog.d/<number>-<slug>.md`, whose first line names its Keep a Changelog section, instead of editing `CHANGELOG.md`'s `[Unreleased]` section; `make check-changelog-fragments [BASE=<ref>]` refuses a malformed fragment and a change that adds to `[Unreleased]`, and `make changelog-assemble VERSION=x.y.z-alpha` cuts the release section from the fragments and writes `VERSION`.
