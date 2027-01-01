Added:

- **A tenant's `enrollment.endorsement_enabled` setting (#3295).** Whether
  an administrator's endorsement may enroll a device; `false` until the tenant
  sets it. `qrdb tenant enrollment set <id> --endorsement-enabled=true`
  and the enrollment operation of every transport set it beside `ek_required`:
  one set names either or both and leaves the other as it is. REST and MCP
  refuse a set that gives either as `null`, and store nothing. `get` answers
  both, and each setting changed has its own audit record; a node without an
  audit logger refuses a set that names `endorsement_enabled`. qrdb stores and
  answers the setting; the layer that enrolls devices enforces it. In a
  cluster the setting is stored once every member supports it (feature
  `enrollment-endorsement`); until then a set that names it is refused with
  503 / `UNAVAILABLE` and changes nothing. A remote Go SDK transport sends both
  settings in one request only to a server whose capability report, which it
  reads first (`admin:capabilities`), lists that feature; otherwise it returns
  `*transport.CapabilityUnsupportedError` and sends nothing.
