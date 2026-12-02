# qrdb web UI: design system and information architecture

This spec is the source for the UI rows. The foundation lane commits it to the repo as docs/gui/design.md, and every later UI lane reads it there.

## Subject, audience, job

- Subject: qrdb, an encrypted multi-tenant database whose storage is sealed until officers unseal it. It runs standalone or as a raft cluster.
- Audience: platform operators, security officers who hold seal shares, tenant admins, and developers who browse and query their data.
- Primary job: show at a glance whether the system is sealed, healthy and in quorum, and what needs a person's action. Then get each user to their task (an unseal ceremony, a user to activate, a query to run) in as few steps as possible.

## Direction

The theme is a vault's ledger room: cool mineral surfaces, careful typesetting, and one material accent, the seal.

The memorable element is the **signet**, which sits in the context bar. It is a small round mark, drawn in SVG, that shows the seal state of whatever is in scope (the node, the tenant, or the database):

- verdigris ring with an open centre: unsealed;
- wax-red filled disc: sealed;
- a ring drawn in arcs, one per share received: a ceremony waiting for quorum (for example 2 of 3 arcs).

Clicking the signet opens the seal sheet. The signet is the only place the UI takes a visual risk. Everything else is quiet, disciplined and dense enough for operators.

## Tokens

All tokens are CSS custom properties on `:root`, with dark and light themes keyed on `data-theme`. There is one source of truth, and colours are in oklch with a hex fallback in the comments. Remove the duplicate `.engine-*` definitions, the rgba shadows, and the `prefers-color-scheme` switch that disagrees with `data-theme`.

### Colour, dark (default)

| Token | Hex | Use |
|---|---|---|
| `--basalt` | #1A2024 | app background |
| `--felt` | #232B30 | panels, sheets, the rail |
| `--pewter` | #3A454C | borders, dividers, input outlines |
| `--bone` | #E6E3DA | primary text |
| `--lichen` | #98A39B | secondary text, placeholders |
| `--verdigris` | #4FA595 | primary action, focus ring, unsealed state |
| `--wax` | #B8443D | sealed state, destructive actions, errors |
| `--brass` | #C9A55A | warnings and "needs action" (pending joins, users, ceremonies) |

Light theme: `--basalt` #EEF0EE (a cool paper, not cream), `--felt` #FFFFFF, `--pewter` #CDD3D0, `--bone` #1D2428, `--lichen` #5F6B66, `--verdigris` #2F7F71, `--wax` #A23731, `--brass` #8C6A1F.

- Contrast: body text is at least 7:1 on its surface, and secondary text and controls at least 4.5:1. Check every pair in both themes.
- Data series colours (charts, time series, vectors) come from one ordered set of 6 derived from the palette, in the tokens. No colour per engine.

### Type

- UI face: **Schibsted Grotesk** (variable, from fontsource, self-hosted; the UI ships inside the binary and must work offline). If fontsource has no variable package for it, use **Hanken Grotesk**. Remove Inter.
- Data face: **IBM Plex Mono**, only for values that are code or identifiers: keys, SQL, JSON, hashes, revisions, certificate fingerprints. It is never used for labels or decoration.
- Scale (minor third, 14px base for density): 12 / 14 / 16 / 20 / 24 / 29 px. Line-height is 1.45 for body text and 1.2 for titles. Weights are 400, 500 and 650 only.
- Tabular figures (`font-variant-numeric: tabular-nums`) in every table, metric and counter.
- Sentence case everywhere. No all-caps labels, no letter-spaced eyebrows above headings, and no ad-hoc `text-[9px]`/`text-[10px]`.
- Text blocks stay under 80 characters per line.

### Space, shape, depth

- 4px base, with steps 4, 8, 12, 16, 24, 32, 48.
- Radius by hierarchy, not one radius everywhere: inputs and buttons 4px, panels and sheets 8px, the signet and avatars round, tables 0 (they sit inside panels).
- Depth comes from surface steps (basalt, then felt) and 1px pewter borders. Use a single soft shadow, only on floating layers (sheets, menus, the command palette). Cards carry no shadow.
- Motion: 150ms for state changes, 220ms for sheets sliding in. The only unprompted motion is the signet's arcs filling as ceremony shares arrive. Respect `prefers-reduced-motion`.

## Shell

```
+------+-----------------------------------------------------------------+
| rail | context bar: tenant / database switcher ·· mode+node ·· signet  |
|      +-----------------------------------------------------------------+
| q    | Page title                                   [primary action]   |
| Home | one-line description of the page                                |
| Data |-----------------------------------------------------------------+
| Acc. | list or table (full width)                 | detail sheet       |
| Keys |                                            | (opens on select,  |
| Clus.|                                            |  keeps list in     |
| Ops  |                                            |  context, Esc)     |
+------+-----------------------------------------------------------------+
```

- **Left rail**, 232px, collapsible to 56px icons. It is grouped by job, and the group names are plain words, not all-caps.
- **Context bar**: a breadcrumb that is also the scope switcher (tenant, then database), the run mode and node (standalone, or raft with the leader shown), and the signet. Whatever is in scope drives every page.
- **Page header**: the title, one sentence on what the page is for, and one primary action. Secondary actions go in a "More" menu.
- **Detail sheet**: a right side sheet, not a modal, for viewing and editing one item. Modals are only for confirming destructive or irreversible actions. A confirmation names exactly what happens, for example "Delete tenant acme and its 14 users".
- **Router**: hash routes with deep links and working back and forward, for example `#/t/acme/db/orders/sql`, `#/access/users/u-123`, `#/keys/seal`. Every page and every open sheet has a URL.
- **Command palette** (Ctrl/Cmd-K): jump to any page, tenant, database or user, and run the common actions.
- **Responsive**: below 900px the rail becomes a drawer and the sheet becomes full screen. Keyboard focus is always visible as a 2px verdigris ring.

## Information architecture

Items are grouped by the job a person comes to do. Each item lists the features it covers; *(new)* marks a gap the survey found.

1. **Home**: system health, seal state, quorum, capabilities and run mode, and a "Needs your action" list. That list holds pending joins, pending users, ceremonies awaiting shares, credentials near expiry, and backups that failed. It is a list, not a grid of identical stat cards.
2. **Data** (scoped to a database): one workspace whose tool tabs appear when the capability is on.
   - Keys: browse and search keys with a range and prefix scanner; put, put-if-absent and compare-and-swap; revisions, get at revision, compact, restore to revision; put with a lease.
   - Documents (collections). Indexes.
   - SQL: a schema browser (tables, columns, indexes) next to a query editor with its results grid, plus privileges *(new)*.
   - Time series (query, aggregate, retention). Vectors (namespaces, k-NN and hybrid search, rebuild and compact, GPU index status *(new)*). Verifiable log (append, proofs, signed head, rotate key).
   - Watch. Leases and locks. Transactions, batch and import (one import wizard; remove the unused ImportWizard copy or adopt it, never keep both).
3. **Databases**: list and create (the wizard). Per database: protocols (MySQL, PostgreSQL, etcd toggle *(new)*), raft and scale, storage engine, compaction, connection settings, share holders, and per-database seal and unseal *(new)*.
4. **Access**:
   - Tenants: deleted tenants and reconcile *(new)*, metadata and description, quotas, entitlements, trust anchors, delegation policies *(new)*.
   - Users: activate pending *(new)*, suspend and unsuspend, certificate bindings, lookup by name or email *(new)*.
   - Invitations: a list with reissue *(new)*.
   - Roles: reconcile built-in roles *(new)*. Groups.
   - Policies: ABAC *(new)*. Permissions: inspect "what can this identity do" with Authorize *(new)*.
   - Certificates. Auth factors and PIN *(new)*.
5. **Keys and seal**:
   - Seal: init, unseal, seal, change passphrase, enable encryption.
   - Officers and quorum (a quorum view *(new)*). Recovery officers and recovery keys *(new)*. Root tokens *(new)*. Rekey.
   - Ceremonies, as a stepped timeline (numbered steps are right here: it is a sequence), including CSR signing.
   - Tenant keys: DEK status, rotate, retire, rewrap *(new)*.
   - Credentials: versions, rotation policy *(new)*, garbage collection.
6. **Cluster** (raft only):
   - Members: add, remove, promote, add observer, transfer leadership, drain, snapshot *(new for promote, observer and transfer)*.
   - Shards and topology: replica states, state hashes, start and stop shard *(new)*.
   - Joins: join tokens, approve and reject requests, retire join identity *(new)*.
   - Rebalance.
7. **Operations**: backups (create, restore, verify, delete); audit (query, and verify the chain and the replicated chain *(new)*); metrics (charts from `/metrics`, with time ranges); settings (connection, appearance, version, and the daemon on desktop only).

Sign-in: the browser needs an mTLS client certificate or an invitation to redeem. The "unauthenticated" screen explains this in plain steps: which certificate is needed, how to install it, and "Redeem an invitation".

## Components (one of each, in src/components/ui)

Button, IconButton, Field (label, hint, error), TextInput, Select, Toggle, SegmentedControl, Table (sorting, filters, empty state, pagination, sticky header, tabular numbers), Sheet, ConfirmDialog, Menu, Tabs, Toast, EmptyState, StatusDot, Signet, Breadcrumb/ScopeSwitcher, CommandPalette, CodeEditor (SQL/JSON, mono), JsonView, Chart (echarts, themed from the tokens), Skeleton, Timeline (ceremonies).

- Every view uses these. No raw `<table>`, no hand-written daisyUI `modal`, no `card bg-base-200`, no inline `style=`. Remove daisyUI once nothing uses it.
- Delete the components the views no longer use (no compat, ruling 1354).
- Break up the views over ~600 lines (SealManager, TenantManager, VectorView, CollectionView, TimeSeriesView, KVExplorer) into a page plus sections.
- Use lucide icons through the Svelte 5 package (`@lucide/svelte`) rather than the Svelte 4 class components typed as `any`. Every icon gets an accessible name. Users and Groups get different icons.

## Writing

- Name things by what users do, not how the system is built: "Activate user", "Approve join request", "Unseal".
- Button text is the action. The confirmation toast uses the same verb ("Unseal" gives "Unsealed").
- An error says what happened and how to fix it, with no apology.
- An empty state says what to do first, with that action as a button.

## Quality floor

Every lane meets these:
- WCAG 2.2 AA;
- visible focus;
- keyboard paths for every action;
- reduced motion respected;
- both themes checked;
- mobile width checked;
- Playwright specs updated for every changed view (mocked, dom and real-backend as they exist today);
- docs/gui/coverage-matrix.md kept current.
