# changelog.d: one changelog fragment per pull request

A pull request does not edit `CHANGELOG.md`. It writes its changelog entry
here, as its own file, and the release cut moves every fragment into the
release's section of `CHANGELOG.md`. Two pull requests never touch the same
line, so they never conflict over the changelog.

## The rule

- **One file per pull request**, named `<number>-<short-slug>.md`: the issue
  number the pull request works (or the pull request's own number when it has
  no issue), a hyphen, and a short lower-case slug of letters, digits and
  hyphens. For example `2092-changelog-fragments.md`.
- **The first line is `<Section>:`**, where Section is one of the
  [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) headings, exactly as
  spelled here: `Added`, `Changed`, `Deprecated`, `Removed`, `Fixed`,
  `Security`.
- **The rest is the entry**: one or more Markdown list items (`- ...`), written
  as `CHANGELOG.md`'s entries are today. A change that belongs under two
  sections is two fragments, for example `2092-changelog-fragments.md` and
  `2092-changelog-fragments-fix.md`.
- **A pull request with no user-visible change adds no fragment.**

```markdown
Changed:

- **The data tab sets the consistency level (#1880).** A read names strong,
  linearizable or eventual consistency; a write names its write mode.
```

## The checks

- `make check-changelog-fragments` refuses a fragment with a bad name or
  Section line, a symlinked fragment, and a change (`CHANGELOG_BASE...HEAD`)
  that adds non-blank lines to `CHANGELOG.md`'s `[Unreleased]` section: add a
  fragment instead. `CHANGELOG_BASE` defaults to `HEAD^1` (in CI's lint-gates,
  the change under test); `CHANGELOG_BASE=<ref>` checks another range and
  `CHANGELOG_BASE=` skips the `[Unreleased]` check. No change is exempt: the release cut leaves
  `[Unreleased]` empty and adds its section below it.
- `make changelog-assemble VERSION=x.y.z-alpha` is the release cut: it moves
  every fragment, and every entry still under `[Unreleased]`, into a new
  `## [x.y.z-alpha] - <UTC date>` section grouped by Section in the order
  above, writes `VERSION`, and deletes the fragments. See
  [docs/release/user.md](../docs/release/user.md#cutting-a-release).
