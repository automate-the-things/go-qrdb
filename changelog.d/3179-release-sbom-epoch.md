Fixed:

- **A tagged release writes its SBOMs again (#3179).** `make sbom` and `make sbom-image` passed a variable the Makefile no longer defines, so the release runs since v0.59.55-alpha failed and those tags have no release assets.
