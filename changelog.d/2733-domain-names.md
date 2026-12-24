Added:

- **The form of a trusted domain's name (#2733).** One internal check gives a
  DNS name its normal form (lower case, ASCII, no trailing dot) and refuses,
  each with its own error, a wildcard, a string that is no DNS name, and a
  top-level domain such as `com`, `internal` or `co.uk`; `github.io` is
  accepted. Nothing registers a trusted domain yet.
