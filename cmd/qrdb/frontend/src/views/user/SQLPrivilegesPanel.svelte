<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  SQLPrivilegesPanel: an account's grants on this database (SHOW GRANTS),
  revoking one grant, and granting privileges (GRANT), all through the SQL
  engine's privilege catalog (docs/sql/user.md). Revoking and granting both
  confirm first: the first privilege statement on a database switches it to
  default-deny for tenant accounts, permanently (REVOKE never undoes it).
-->
<script lang="ts">
  import type { Client, SQLGrantRequest, SQLPrivilege, SQLTableInfo } from "@qrdb/sdk";
  import { SQL_PRIVILEGES, grantStatement, revokeStatementForGrant } from "@qrdb/sdk/internal/sql-schema";
  import { KeyRound, Search, ShieldPlus, ShieldMinus } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, EmptyState, Field, Select, Table, TextInput } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";

  let { client, database }: { client: Client; database: string } = $props();

  type GrantRow = { line: string; revoke: string | null };

  // Lookup
  let grantee = $state("");
  let shownFor = $state("");
  let grants: GrantRow[] = $state([]);
  let looking = $state(false);
  let lookupError = $state("");

  // Revoke
  let revokeOpen = $state(false);
  let revoking: GrantRow | null = $state(null);
  let revokeBusy = $state(false);

  // Grant form
  let tables: SQLTableInfo[] = $state([]);
  let formGrantee = $state("");
  // GRANT OPTION is the "With grant option" box below, and USAGE grants
  // nothing, so the checkboxes list the data privileges only.
  const GRANTABLE = SQL_PRIVILEGES.filter((p) => p !== "GRANT OPTION" && p !== "USAGE");
  let picked: SQLPrivilege[] = $state([]);
  let table = $state("");
  let columnsText = $state("");
  let withGrantOption = $state(false);
  let formError = $state("");
  let grantOpen = $state(false);
  let grantBusy = $state(false);

  const grantColumns: Column<GrantRow>[] = [
    { id: "line", label: "Grant", mono: true },
    { id: "actions", label: "", width: "8rem" },
  ];

  const tableOptions = $derived([
    { value: "", label: `Every table in ${database}` },
    ...tables.map((t) => ({ value: t.name, label: t.name })),
  ]);

  function message(err: unknown): string {
    return err instanceof Error ? err.message : String(err);
  }

  /** Turns a server refusal into what failed and how to fix it. */
  function explain(action: string, err: unknown): string {
    const m = message(err);
    if (m.includes("MVCC-backed shard")) {
      return `Could not ${action}: the privilege catalog needs an MVCC state machine. Set raft.sm_type: mvcc for this database's server, then retry.`;
    }
    // Only the server's permission refusal (MySQL's "Access denied for user
    // ..." or "... command denied to user ...") means the caller lacks GRANT
    // OPTION; a parser refusal that merely names GRANT OPTION shows as itself.
    if (/access denied for user|command denied to user/i.test(m)) {
      return `Could not ${action}: your account lacks GRANT OPTION on ${database}. Ask an account holding it to grant you GRANT OPTION, then retry.`;
    }
    if (m.includes("authenticated session identity")) {
      return `Could not ${action}: the server has no session identity for you. Enter an account name to show its grants.`;
    }
    return `Could not ${action}: ${m}`;
  }

  function request(): SQLGrantRequest {
    const req: SQLGrantRequest = {
      // The account name is sent as entered: a stored name may begin or end
      // with spaces, so trimming would name another account. Trimming only
      // detects a blank entry (askGrant).
      grantee: formGrantee,
      privileges: picked,
      // Blank entries are kept, not dropped, so askGrant refuses them: a
      // dropped entry would widen a column grant to the table or database.
      columns: columnsText.trim() === "" ? [] : columnsText.split(",").map((c) => c.trim()),
      // GRANT OPTION is database-wide authority: it is offered only at
      // database scope, where it is what the form says it is.
      withGrantOption: withGrantOption && !table,
    };
    return table ? { ...req, table } : req;
  }

  const preview = $derived.by(() => {
    try {
      return grantStatement(database, request());
    } catch {
      return "";
    }
  });

  // scope counts database changes. Every lookup and mutation captures it
  // before its first await and drops its completion when the panel has moved
  // to another database since: a stale SHOW GRANTS from database A must never
  // land under B's heading, where Revoke would replay A's database-qualified
  // target (the server resolves that explicit database, not the current one).
  // Plain variable, not $state: the database effect below writes it and must
  // not subscribe to it.
  let scope = 0;
  // lookup counts SHOW GRANTS requests: only the latest one's success,
  // failure and loading state is applied, so a lookup still pending when a
  // revoke or grant refreshes the list can never put back what it changed.
  let lookup = 0;

  async function showGrants(): Promise<void> {
    const mine = scope;
    const gen = ++lookup;
    const db = database;
    looking = true;
    lookupError = "";
    // The account name is sent as entered (see request); a blank entry asks
    // for the caller's own grants.
    const who = grantee.trim() === "" ? "" : grantee;
    try {
      const lines = await client.sql.showGrants(db, who || undefined);
      if (mine !== scope || gen !== lookup) return;
      grants = lines.map((line) => ({ line, revoke: revokeStatementForGrant(line) }));
      shownFor = who || "your account";
    } catch (err: unknown) {
      if (mine !== scope || gen !== lookup) return;
      grants = [];
      shownFor = "";
      lookupError = explain("show grants", err);
    } finally {
      if (mine === scope && gen === lookup) looking = false;
    }
  }

  function askRevoke(row: GrantRow): void {
    revoking = row;
    revokeOpen = true;
  }

  async function confirmRevoke(): Promise<void> {
    const row = revoking;
    if (!row) return;
    const mine = scope;
    revokeBusy = true;
    try {
      await client.sql.revokeGrant(database, row.line);
      showToast("success", `Revoked: ${row.revoke ?? row.line}`);
      if (mine !== scope) return;
      revokeOpen = false;
      await showGrants();
    } catch (err: unknown) {
      showToast("error", explain("revoke", err));
    } finally {
      if (mine === scope) revokeBusy = false;
    }
  }

  // ALL PRIVILEGES covers every other data privilege and takes no column
  // list, so it is exclusive: picking it clears the others and the columns,
  // and picking another privilege clears it.
  const allPicked = $derived(picked.includes("ALL PRIVILEGES"));

  function togglePrivilege(p: SQLPrivilege, on: boolean): void {
    if (!on) {
      picked = picked.filter((x) => x !== p);
    } else if (p === "ALL PRIVILEGES") {
      picked = [p];
      columnsText = "";
    } else {
      picked = [...picked.filter((x) => x !== "ALL PRIVILEGES"), p];
    }
  }

  function askGrant(): void {
    formError = "";
    const req = request();
    if (req.grantee.trim() === "") {
      formError = "Enter the account to grant to.";
      return;
    }
    if (req.privileges.length === 0) {
      formError = "Pick at least one privilege.";
      return;
    }
    if (req.columns?.some((c) => c === "")) {
      formError = "Columns has an empty entry: name each column, separated by commas, or clear the field.";
      return;
    }
    if ((req.columns?.length ?? 0) > 0 && !req.table) {
      formError = "Column privileges need a table: pick one, or clear the columns.";
      return;
    }
    grantOpen = true;
  }

  async function confirmGrant(): Promise<void> {
    const mine = scope;
    grantBusy = true;
    const req = request();
    try {
      await client.sql.grant(database, req);
      showToast("success", `Granted ${req.privileges.join(", ")} to ${req.grantee}`);
      if (mine !== scope) return;
      grantOpen = false;
      grantee = req.grantee;
      await showGrants();
    } catch (err: unknown) {
      if (mine !== scope) {
        showToast("error", explain("grant", err));
        return;
      }
      grantOpen = false;
      formError = explain("grant", err);
      showToast("error", formError);
    } finally {
      if (mine === scope) grantBusy = false;
    }
  }

  $effect(() => {
    const db = database;
    // A new database invalidates every lookup and mutation in flight, and
    // closes any confirm still naming the old database's grant.
    scope += 1;
    const mine = scope;
    grants = [];
    shownFor = "";
    lookupError = "";
    looking = false;
    revokeOpen = false;
    revoking = null;
    revokeBusy = false;
    grantOpen = false;
    grantBusy = false;
    formError = "";
    tables = [];
    table = "";
    client.sql
      .listTables(db)
      .then((t) => {
        if (mine === scope) tables = t;
      })
      .catch(() => {
        if (mine === scope) tables = [];
      });
  });
</script>

<section class="flex flex-col gap-6" data-testid="sql-privileges">
  <div class="flex flex-col gap-3">
    <h2 class="text-sm font-semibold">Grants on {database}</h2>
    <form
      class="flex items-end gap-2"
      onsubmit={(e) => {
        e.preventDefault();
        void showGrants();
      }}
    >
      <div class="flex-1">
        <Field label="Account" hint="Leave empty to show your own grants">
          {#snippet control(a)}<TextInput {...a} mono bind:value={grantee} placeholder="alice" />{/snippet}
        </Field>
      </div>
      <Button type="submit" variant="secondary" icon={Search} busy={looking}>Show grants</Button>
    </form>

    {#if lookupError}
      <p role="alert" class="text-sm text-wax" data-testid="sql-grants-error">{lookupError}</p>
    {/if}

    {#if shownFor}
      <Table
        columns={grantColumns}
        rows={grants}
        rowkey={(g) => g.line}
        caption={`Grants for ${shownFor}`}
        data-testid="sql-grants"
      >
        {#snippet cell(row, col)}
          {#if col.id === "actions"}
            {#if row.revoke}
              <Button variant="danger" size="sm" icon={ShieldMinus} onclick={() => askRevoke(row)}>Revoke</Button>
            {/if}
          {:else}
            <span class="font-mono text-sm">{row.line}</span>
          {/if}
        {/snippet}
        {#snippet empty()}
          <EmptyState icon={KeyRound} title="No grants" description="This account holds no grants. Grant privileges below." />
        {/snippet}
      </Table>
    {/if}
  </div>

  <form
    class="flex flex-col gap-3"
    data-testid="sql-grant-form"
    onsubmit={(e) => {
      e.preventDefault();
      askGrant();
    }}
  >
    <h2 class="text-sm font-semibold">Grant privileges</h2>
    <Field label="Account" required>
      {#snippet control(a)}<TextInput {...a} mono bind:value={formGrantee} placeholder="alice" />{/snippet}
    </Field>
    <fieldset class="flex flex-col gap-1">
      <legend class="text-sm font-medium">Privileges</legend>
      <div class="flex flex-wrap gap-3">
        {#each GRANTABLE as p (p)}
          <label class="flex items-center gap-1 text-sm">
            <input
              type="checkbox"
              checked={picked.includes(p)}
              onchange={(e) => togglePrivilege(p, e.currentTarget.checked)}
            />
            {p}
          </label>
        {/each}
      </div>
    </fieldset>
    <Field label="Table" hint="Database-wide unless you pick a table">
      {#snippet control(a)}<Select {...a} bind:value={table} options={tableOptions} />{/snippet}
    </Field>
    <Field
      label="Columns"
      hint={allPicked
        ? "ALL PRIVILEGES is database- or table-wide; it takes no column list"
        : "Comma-separated; limits the privileges to these columns of the table"}
    >
      {#snippet control(a)}<TextInput
          {...a}
          mono
          bind:value={columnsText}
          placeholder="id, total"
          disabled={allPicked}
          data-testid="sql-grant-columns"
        />{/snippet}
    </Field>
    <label class="flex items-center gap-2 text-sm">
      <input
        type="checkbox"
        bind:checked={withGrantOption}
        disabled={table !== ""}
        data-testid="sql-grant-option"
      />
      {#if table === ""}
        With GRANT OPTION: the account may grant and revoke any privilege on {database}, for any account, not only these
      {:else}
        GRANT OPTION is database-wide: pick "Every table in {database}" to grant it
      {/if}
    </label>
    {#if formError}
      <p role="alert" class="text-sm text-wax" data-testid="sql-grant-error">{formError}</p>
    {/if}
    <div>
      <Button type="submit" variant="primary" icon={ShieldPlus}>Grant</Button>
    </div>
  </form>
</section>

<ConfirmDialog
  bind:open={revokeOpen}
  title="Revoke grant"
  message={revoking
    ? `Run ${revoking.revoke}. The account loses these privileges on ${database} at once.`
    : ""}
  confirmLabel="Revoke"
  busy={revokeBusy}
  onconfirm={confirmRevoke}
  data-testid="sql-revoke-confirm"
/>

<ConfirmDialog
  bind:open={grantOpen}
  title="Grant privileges"
  message={`Run ${preview}.${request().withGrantOption ? ` WITH GRANT OPTION lets the account grant and revoke any privilege on ${database}, for any account, not only the ones selected here.` : ""} If this is the first privilege statement on ${database}, the database switches to default-deny for good: tenant accounts with no grant lose access to it. This change is permanent: REVOKE does not undo it, and nothing returns the database to unrestricted.`}
  confirmLabel="Grant"
  busy={grantBusy}
  onconfirm={confirmGrant}
  data-testid="sql-grant-confirm"
/>
