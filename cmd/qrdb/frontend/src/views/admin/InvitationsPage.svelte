<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Invitations (#/access/invitations): the outstanding invitations, that is
  every pending account with no certificate binding, the accounts an
  invitation can still be reissued for. Reissue (?sheet=reissue-<userId>)
  issues a fresh one-time token after a confirmation that the earlier token
  stops working, and shows the new token once. An invitation's expiry is not
  readable from the node, so the list shows the accounts, not the tokens.
-->
<script lang="ts">
  import type { Client, Invitation, User } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Copy, MailPlus, RefreshCw } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, EmptyState, Sheet, Table } from "../../components/ui/index.ts";
  import type { Column } from "../../components/ui/index.ts";
  import { adminPath, closeSheet, openSheet, routerStore } from "../../lib/router/index.ts";
  import { errorText } from "../cluster/cluster-form.ts";
  import { listAllUsers } from "../home/homeData.ts";

  let { client }: { client: Client } = $props();

  let users = $state<User[]>([]);
  let listError = $state("");
  let listBusy = $state(false);
  let loaded = $state(false);
  let busy = $state(false);
  let confirmOpen = $state(false);
  let reissueError = $state("");
  let reissueWarning = $state("");
  /** The token issued in this sheet, shown once; cleared when the sheet changes. */
  let issued = $state<Invitation | null>(null);
  // Identity of the latest list request; a newer one drops it.
  let listRequest = 0;

  /** Accounts an invitation can be reissued for (pkg/service/invitation.go reinvite). */
  function isOutstanding(u: User): boolean {
    return u.lifecycle === "pending" && (u.certBindings ?? []).length === 0;
  }

  let invitations = $derived(users.filter(isOutstanding));
  let sheet = $derived(routerStore.sheet ?? "");
  let targetId = $derived(sheet.startsWith("reissue-") ? sheet.slice("reissue-".length) : null);
  let target = $derived(
    targetId === null ? null : (invitations.find((u) => u.id === targetId) ?? null),
  );
  // The issued token belongs to the sheet it was issued in; another sheet
  // (or none) never shows it.
  let shownIssued = $derived(issued !== null && targetId !== null ? issued : null);
  let issuedFor = $state<string | null>(null);

  $effect(() => {
    if (targetId !== issuedFor) {
      issued = null;
      issuedFor = null;
      reissueError = "";
      reissueWarning = "";
    }
  });

  const columns: Column<User>[] = [
    { id: "username", label: "Username", sortable: true },
    { id: "email", label: "Email", sortable: true, value: (r) => r.email ?? "" },
    { id: "name", label: "Name", sortable: true, value: (r) => r.name ?? "" },
    { id: "tenantId", label: "Tenant", sortable: true },
    { id: "createdAt", label: "Created", sortable: true, value: (r) => r.createdAt ?? "" },
    { id: "actions", label: "Actions" },
  ];

  function cellText(row: User, col: Column<User>): string {
    if (col.value) return String(col.value(row) ?? "");
    const v = (row as unknown as Record<string, unknown>)[col.id];
    return typeof v === "string" ? v : "";
  }

  async function load(): Promise<void> {
    const request = ++listRequest;
    listBusy = true;
    try {
      const all = await listAllUsers(client);
      if (request !== listRequest) return;
      users = all;
      listError = "";
    } catch (err: unknown) {
      if (request !== listRequest) return;
      users = [];
      listError = `The node did not return its users: ${errorText(err)}. Check the connection and your access, then refresh.`;
      showToast("error", `${errorText(err)}.`);
    } finally {
      if (request === listRequest) {
        listBusy = false;
        loaded = true;
      }
    }
  }

  function openReissue(u: User): void {
    reissueError = "";
    reissueWarning = "";
    issued = null;
    issuedFor = null;
    openSheet(`reissue-${u.id}`);
  }

  function goInvite(): void {
    window.location.hash = adminPath("users");
  }

  /** Plain text for a refused reissue. */
  function reissueRefusal(err: unknown, username: string): string {
    const text = errorText(err);
    if (/not awaiting its first credential/i.test(text)) {
      return `${username} is no longer pending: the account has redeemed an invitation or was activated. There is nothing to reissue; reload the list.`;
    }
    if (/concurrent reissue|aborted/i.test(text)) {
      return `Another reissue or a redemption for ${username} won. Reload the list and try again if the account is still pending.`;
    }
    if (/not found/i.test(text)) {
      return `No account named ${username} was found. Reload the list.`;
    }
    return `The invitation was not reissued: ${text}.`;
  }

  async function reissue(): Promise<void> {
    const u = target;
    if (u === null) return;
    const sheetId = `reissue-${u.id}`;
    busy = true;
    reissueError = "";
    reissueWarning = "";
    try {
      // Only the username: the node refuses email, name or roles on a
      // re-invite of an existing account.
      const inv = await client.invitations.invite({ username: u.username });
      confirmOpen = false;
      if (routerStore.sheet !== sheetId) return;
      issued = inv;
      issuedFor = u.id;
      if (inv.created || String(inv.userID) !== u.id) {
        reissueWarning = `The node issued this invitation for ${inv.username} in tenant ${inv.tenantID}, a different account from the one listed: invitations are issued in your own tenant. Deliver the token only to that account's holder.`;
      }
      showToast("success", `Invitation for ${u.username} reissued`);
      await load();
    } catch (err: unknown) {
      confirmOpen = false;
      reissueError = reissueRefusal(err, u.username);
      showToast("error", `${errorText(err)}.`);
    } finally {
      busy = false;
    }
  }

  async function copyToken(): Promise<void> {
    if (shownIssued === null) return;
    try {
      await navigator.clipboard.writeText(shownIssued.token);
      showToast("success", "Token copied to the clipboard");
    } catch {
      // The clipboard can be refused; the token is still selectable text.
      showToast("error", "The token was not copied; select it and copy it by hand");
    }
  }

  onMount(() => {
    void load();
  });
</script>

<div class="flex flex-col gap-8" data-testid="invitations-page">
  <header class="flex flex-wrap items-start justify-between gap-3">
    <div>
      <h1 class="text-2xl font-semibold">Invitations</h1>
      <p class="text-sm text-lichen">
        Accounts invited but not yet enrolled. Reissue one to send a fresh one-time token; the
        earlier token stops working.
      </p>
    </div>
    <div class="flex flex-wrap gap-2">
      <Button
        icon={RefreshCw}
        busy={listBusy}
        onclick={() => void load()}
        data-testid="invitations-refresh">Refresh</Button
      >
    </div>
  </header>

  {#if listError !== ""}
    <p role="alert" class="text-sm" data-testid="invitations-error">{listError}</p>
  {/if}

  {#if loaded && listError === "" && invitations.length === 0}
    <EmptyState
      icon={MailPlus}
      title="No invitation is outstanding"
      description="Every invited account has enrolled. Invite a user from Users to send a new invitation."
      actionLabel="Invite user"
      actionIcon={MailPlus}
      onaction={goInvite}
      data-testid="invitations-empty"
    />
  {:else}
    <Table
      {columns}
      rows={invitations}
      rowkey={(r) => r.id}
      caption="Outstanding invitations"
      filterable
      data-testid="invitations-table"
    >
      {#snippet cell(row, col)}
        {#if col.id === "actions"}
          <Button
            icon={RefreshCw}
            onclick={() => openReissue(row)}
            aria-label={`Reissue invitation for ${row.username}`}
            data-testid={`invitations-reissue-${row.id}`}>Reissue</Button
          >
        {:else}
          {cellText(row, col)}
        {/if}
      {/snippet}
      {#snippet empty()}
        <span>{listBusy ? "Loading the invitations." : "No invitation is outstanding."}</span>
      {/snippet}
    </Table>
  {/if}
</div>

<Sheet
  open={targetId !== null}
  title={target === null && shownIssued === null
    ? "Reissue invitation"
    : `Reissue invitation for ${target?.username ?? shownIssued?.username ?? ""}`}
  description="A fresh one-time token replaces the earlier one, which stops working."
  onclose={closeSheet}
  data-testid="invitation-reissue-sheet"
>
  {#if shownIssued !== null}
    <div class="flex flex-col gap-3 text-sm" data-testid="invitation-reissued">
      <p>
        This token is shown once. Deliver it to {shownIssued.username} out of band; they redeem it themselves
        and enrol their own key.
      </p>
      {#if reissueWarning !== ""}
        <p role="alert" data-testid="invitation-reissue-warning">{reissueWarning}</p>
      {/if}
      <dl class="flex flex-col gap-3">
        <div>
          <dt class="text-lichen">Tenant</dt>
          <dd class="font-mono" data-testid="invitation-reissued-tenant">{shownIssued.tenantID}</dd>
        </div>
        <div>
          <dt class="text-lichen">One-time token</dt>
          <dd class="break-all font-mono" data-testid="invitation-reissued-token">
            {shownIssued.token}
          </dd>
        </div>
        <div>
          <dt class="text-lichen">Expires</dt>
          <dd data-testid="invitation-reissued-expires">{shownIssued.expiresAt}</dd>
        </div>
      </dl>
      <div>
        <Button icon={Copy} onclick={() => void copyToken()} data-testid="invitation-reissued-copy"
          >Copy token</Button
        >
      </div>
    </div>
  {:else if target === null}
    <p class="text-sm text-lichen" data-testid="invitation-reissue-missing">
      {listBusy && !loaded
        ? "Loading the invitations."
        : "This account has no outstanding invitation: it has enrolled, or it is not in the list. Refresh the list, then open it again."}
    </p>
  {:else}
    <dl class="flex flex-col gap-3 text-sm" data-testid="invitation-reissue-detail">
      <div>
        <dt class="text-lichen">Username</dt>
        <dd>{target.username}</dd>
      </div>
      <div>
        <dt class="text-lichen">Email</dt>
        <dd>{target.email ?? ""}</dd>
      </div>
      <div>
        <dt class="text-lichen">Name</dt>
        <dd>{target.name ?? ""}</dd>
      </div>
      <div>
        <dt class="text-lichen">Tenant</dt>
        <dd class="font-mono">{target.tenantId}</dd>
      </div>
      <div>
        <dt class="text-lichen">Created</dt>
        <dd>{target.createdAt ?? ""}</dd>
      </div>
    </dl>
    {#if reissueError !== ""}
      <p role="alert" class="mt-4 text-sm" data-testid="invitation-reissue-error">{reissueError}</p>
    {/if}
  {/if}
  {#snippet footer()}
    {#if shownIssued === null && target !== null}
      <Button
        variant="primary"
        icon={MailPlus}
        onclick={() => (confirmOpen = true)}
        data-testid="invitation-reissue">Reissue invitation</Button
      >
    {:else if shownIssued !== null}
      <Button onclick={closeSheet} data-testid="invitation-reissued-done">Done</Button>
    {/if}
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmOpen}
  title="Reissue invitation"
  message={target === null
    ? ""
    : `Issue a fresh one-time token for ${target.username}. The token sent before stops working at once; only the new one can be redeemed. The invitation is issued in your own tenant.`}
  confirmLabel="Reissue invitation"
  {busy}
  onconfirm={reissue}
  data-testid="invitation-reissue-confirm"
/>
