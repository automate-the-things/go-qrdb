Added:

- **`qrdbd version` prints the build tags (#3210).** A `tags:` line lists the tags the binary was built with, sorted, or `none`. Go code reads the same list with `release.BuildTags()`.
