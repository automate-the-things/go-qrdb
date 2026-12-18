Fixed:

- **An index create during a rolling upgrade no longer leaves members in different states (#2633).** The rules that keep an index's definition on a key-order rebuild and record it in the index catalog now travel in their own command form, the create flag `IndexCreateFlagKeyOrderRecord`, which the index service proposes only once every member has the cluster feature `index-key-order-record`. A create without the flag is applied by the rules of the release before, so old and new members of one group apply it alike, and an old member refuses the new form instead of applying it by the older rules.

  Operator note: after every node runs this release, run `index create` again for a text index built in value order before the upgrade; it is rebuilt once and its definition is recorded in the index catalog, which a restart or a snapshot restore reads back.
