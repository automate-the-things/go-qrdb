Added:

- **A verifiable log takes cosignatures over every transport (#2231).**
  `VlogAddCosignatures` (`POST /vlog/cosignatures`, the MCP tool
  `qrdb_vlog_add_cosignatures`, `qrdb vlog add-cosignatures`) hands in a
  checkpoint with its cosigners' lines, under the new permission `vlog:cosign`
  that Admin and Operator hold. `VlogCreate` takes the cosigners, in the Go
  SDK as `VlogCosignerKey`, and the threshold. `VlogHead` reports who signed,
  when, and whether the threshold is met, and with `cosigned` returns the newest
  checkpoint that meets it, of the last 1000.

Changed:

- **`VlogHead` in the Go SDK takes a `*vlogwire.HeadRequest` (#2231).** It took
  a `*vlogwire.LogRequest`; the `Log` field is the same.
