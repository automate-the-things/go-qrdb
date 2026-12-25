Added:

- **A peer without attested standing is held to the open verbs (#2858).** The
  authorization step every transport shares can hold such a peer to a named set
  of permissions and methods, each up to a limit per identity. Every other
  request is refused with the reason of the peer's last verdict. Nothing
  installs this yet, so every caller is authorized as before.
