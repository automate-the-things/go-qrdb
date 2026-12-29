Added:

- **A tenant's `enrollment.endorsement_enabled` setting (#3295).** Whether
  an administrator's endorsement may enroll a device; `false` until the tenant
  sets it. `qrdb tenant enrollment set <id> --endorsement-enabled=true`
  and the enrollment operation of every transport set it beside `ek_required`:
  one set names either or both and leaves the other as it is. `get` answers
  both, and each setting changed has its own audit record. qrdb stores and
  answers the setting; the layer that enrolls devices enforces it.
