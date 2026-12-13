Added:

- **Access > Invitations lists pending accounts and reissues one (#1793).**
  The page lists accounts not yet bound to a credential and reissues an
  invitation behind a confirmation; `?sheet=reissue-<id>` links to it. An
  optional key pin fingerprint pins the reissued token to the invitee's key;
  left blank, the token is unpinned, as an earlier pin is not carried over.
- **Access > Users is rebuilt on the design system (#1793).** The list filters
  by lifecycle state (`?filter=pending`), activates a pending user from its
  row, and opens a user sheet (`?sheet=user-<id>`) with the user's lifecycle,
  roles and certificate bindings.
