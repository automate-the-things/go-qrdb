Security:

- **Go 1.27.5 in the `go` directive and the CI workflows (#2263).** govulncheck reports GO-2026-7037, GO-2026-7038, GO-2026-7039, GO-2026-7049, GO-2026-7051 and GO-2026-7052 in go1.27.4 (encoding/json, mime/multipart, net/http, net/http/internal/http2), fixed in go1.27.5. The `go` directive of every module and `GO_VERSION` in the batch, ci, nightly and release workflows move to 1.27.5, matching the Go 1.27.5 images and `GO_IMAGE` pin already on main.
