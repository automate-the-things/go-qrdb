Added:

- **The desktop app creates the tenant DEK key file (#2874).** The first Rotate
  of the default keyring on an embedded server whose tenant has no key file creates it in `dek-keys`
  (32 random bytes, mode 0600), so no file has to be placed by hand. An
  existing file is never replaced: Rotate refuses one of the wrong size, or one
  that others than its owner may access, and refuses when the file is gone
  while the tenant already holds keys. `qrdbd` is unchanged: its operator
  places the file.
