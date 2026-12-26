Fixed:

- **`make licence-check` reads whole SPDX expressions (#2818).** A licence that applies beside a choice, as in `(MIT OR ISC) AND (GPL-3.0)`, is checked, and an expression the check cannot read fails. A choice a licence file states no longer hides the other licences in that file. The repository's own modules are no longer reported as dependencies; code they bundle still is.
- **`make release-assets-check` holds each SBOM to its artifact (#2818).** It fails on an SBOM that is malformed, lists no component, or describes another artifact, version or build, and on an SDK tarball without its licence files.
- **Packing the TypeScript SDK keeps the SDK directory's own licence files (#2818).**
