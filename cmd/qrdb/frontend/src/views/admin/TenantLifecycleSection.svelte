<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Tenant lifecycle section of the Tenants page: each tenant's status
  (active, suspended, disabled) with the moves pkg/tenant allows from it, and
  sealing its encryption barrier. Every action asks first, names what happens,
  and says what came of it.
-->
<script lang="ts">
  import type { Client, TenantInfo, TenantStatus } from "@qrdb/sdk";
  import { Ban, CirclePause, CirclePlay, Lock } from "@lucide/svelte";
  import { showToast } from "$stores/toast.svelte.ts";
  import { Button, ConfirmDialog, StatusDot } from "../../components/ui/index.ts";
  import type { IconComponent, Tone } from "../../components/ui/index.ts";
  import { errorText } from "./tenantDefault.ts";

  let {
    client,
    tenants,
    onchanged,
  }: {
    client: Client;
    tenants: readonly TenantInfo[];
    /** Re-reads the tenant list after a status change. */
    onchanged: () => Promise<void>;
  } = $props();

  /** One action a person can take on a tenant. */
  interface Action {
    kind: "seal" | TenantStatus;
    tenant: TenantInfo;
  }

  /**
   * A tenant's status as the page shows it: a known status, or "unset" for a
   * record whose stored status is empty or one pkg/tenant does not know
   * (the desktop transport omits an empty status, REST sends ""). pkg/tenant
   * treats such a record as not active.
   */
  type Shown = TenantStatus | "unset";

  /**
   * The status moves pkg/tenant/status.go allows, in button order. An unset
   * status may move to any known one, so an administrator can repair it.
   */
  const transitions: Record<Shown, readonly TenantStatus[]> = {
    active: ["suspended", "disabled"],
    suspended: ["active", "disabled"],
    disabled: ["active"],
    unset: ["active", "suspended", "disabled"],
  };

  const statusTone: Record<Shown, Tone> = {
    active: "ok",
    suspended: "warn",
    disabled: "danger",
    unset: "danger",
  };

  const statusLabel: Record<Shown, string> = {
    active: "Active",
    suspended: "Suspended",
    disabled: "Disabled",
    unset: "No status (not in service)",
  };

  /** Button text: the action ("Suspend"), and the outcome's verb ("Suspended"). */
  const verbs: Record<Action["kind"], { act: string; done: string; icon: IconComponent }> = {
    seal: { act: "Seal barrier", done: "barrier sealed", icon: Lock },
    active: { act: "Activate", done: "activated", icon: CirclePlay },
    suspended: { act: "Suspend", done: "suspended", icon: CirclePause },
    disabled: { act: "Disable", done: "disabled", icon: Ban },
  };

  let pending = $state<Action | null>(null);
  let confirmOpen = $state(false);
  let busy = $state(false);
  /** The last action's outcome, kept on the page after the toast fades. */
  let outcome = $state<{ ok: boolean; text: string } | null>(null);

  /** The status to show; anything but a known status is "unset". */
  function statusOf(t: TenantInfo): Shown {
    // The wire may carry no status, "" or an unknown value, whatever the type says.
    const s: unknown = t.status;
    return s === "active" || s === "suspended" || s === "disabled" ? s : "unset";
  }

  /**
   * A Shamir tenant barrier the page cannot seal: TenantService.TenantBarrierSeal
   * refuses it (ErrShamirBarrierRequiresQuorum), and only a quorum of its share
   * holders with op=seal seals it. The page says how, as the unseal flow does.
   */
  let quorum = $state<{ tenantId: string; threshold: number; total: number } | null>(null);
  /** The tenant whose barrier strategy is being read before a seal. */
  let checking = $state<string | null>(null);

  function ask(kind: Action["kind"], tenant: TenantInfo): void {
    quorum = null;
    pending = { kind, tenant };
    confirmOpen = true;
  }

  /**
   * Seal asks the barrier's strategy first: a Shamir barrier is sealed by its
   * holders, so the page gives their instructions instead of offering an
   * operation the server always refuses. If the strategy cannot be read the
   * confirmation opens and the server's answer is shown.
   */
  async function askSeal(tenant: TenantInfo): Promise<void> {
    quorum = null;
    checking = tenant.id;
    try {
      const status = await client.tenants.barrierStatus(tenant.id);
      if (status.strategy === "shamir") {
        quorum = { tenantId: tenant.id, threshold: status.shamirThreshold ?? 0, total: status.shamirTotal ?? 0 };
        outcome = null;
        return;
      }
    } catch {
      // Fall through: the seal's own refusal names the reason and the remedy.
    } finally {
      checking = null;
    }
    ask("seal", tenant);
  }

  /** What the confirmation says will happen. */
  function consequence(a: Action): string {
    const id = a.tenant.id;
    switch (a.kind) {
      case "seal":
        return `Seal tenant ${id}'s encryption barrier. Its data cannot be read until its barrier is unsealed again, with its passphrase or by a quorum of its share holders.`;
      case "suspended":
        return `Suspend tenant ${id}. It is taken out of service until an administrator activates it again.`;
      case "disabled":
        return `Disable tenant ${id}. It is taken out of service until a system administrator activates it again.`;
      case "active":
        return `Activate tenant ${id}. It returns to normal service.`;
    }
  }

  /** How to fix a refused action, after the server's reason. */
  function remedy(a: Action): string {
    if (a.kind === "seal") {
      return `If the barrier is not initialized, initialize it under Barrier management; if it is held by share holders, a quorum of them seals it (qrdb tenant barrier-quorum submit --op seal --tenant-id ${a.tenant.id}); otherwise check that you may seal tenant barriers, then retry`;
    }
    return `Check that you may set tenant status and that ${a.tenant.id} can move from ${statusOf(a.tenant) === "unset" ? "no status" : statusOf(a.tenant)} to ${a.kind}, then retry`;
  }

  async function run(): Promise<void> {
    const a = pending;
    if (a === null) return;
    const id = a.tenant.id;
    busy = true;
    try {
      if (a.kind === "seal") {
        await client.tenants.barrierSeal(id);
      } else {
        await client.tenants.update(id, { status: a.kind });
      }
      const text = `Tenant "${id}" ${verbs[a.kind].done}`;
      outcome = { ok: true, text };
      showToast("success", text);
      if (a.kind !== "seal") await onchanged();
    } catch (err: unknown) {
      const text = `Could not ${verbs[a.kind].act.toLowerCase()} for tenant "${id}": ${errorText(err, "the server refused")}. ${remedy(a)}.`;
      outcome = { ok: false, text };
      showToast("error", text);
    } finally {
      busy = false;
      confirmOpen = false;
      pending = null;
    }
  }
</script>

<section
  aria-labelledby="tenant-lifecycle-title"
  class="flex flex-col gap-3 rounded-lg border border-pewter bg-felt px-4 py-4"
  data-testid="tenant-lifecycle"
>
  <div>
    <h2 id="tenant-lifecycle-title" class="text-base font-medium">Status and seal</h2>
    <p class="text-sm text-lichen">
      Suspend, disable or activate a tenant, or seal its encryption barrier.
    </p>
  </div>

  {#if outcome !== null}
    <p
      role={outcome.ok ? "status" : "alert"}
      class={outcome.ok ? "text-sm text-bone" : "text-sm text-wax"}
      data-testid="tenant-lifecycle-outcome"
    >
      {outcome.text}
    </p>
  {/if}

  {#if quorum !== null}
    <!-- A Shamir barrier is sealed by a quorum of its holders; their keys never enter this page. -->
    <div role="status" class="flex flex-col gap-2 text-sm text-bone" data-testid="tenant-seal-quorum">
      <p>
        Tenant {quorum.tenantId}'s barrier is held by its share holders: {quorum.threshold} of {quorum.total}
        must submit to seal it. Each holder submits from the qrdb CLI
        (<span class="font-mono">qrdb tenant barrier-quorum submit --op seal --tenant-id {quorum.tenantId}</span>)
        or the desktop app.
      </p>
      <div>
        <Button size="sm" variant="ghost" onclick={() => (quorum = null)} data-testid="tenant-seal-quorum-close"
          >Close</Button
        >
      </div>
    </div>
  {/if}

  <!-- A list, not a second table: the tenant table above stays the page's one list of tenants. -->
  <ul aria-label="Tenant status" class="flex flex-col divide-y divide-pewter" data-testid="tenant-lifecycle-list">
    {#each tenants as t (t.id)}
      <li class="flex flex-wrap items-center gap-3 py-2" data-testid="tenant-lifecycle-row-{t.id}">
        <span class="min-w-32 font-mono text-sm">{t.id}</span>
        <span data-testid="tenant-status-{t.id}">
          <StatusDot tone={statusTone[statusOf(t)]} label={statusLabel[statusOf(t)]} />
        </span>
        <div class="ml-auto flex flex-wrap gap-2">
          {#each transitions[statusOf(t)] as to (to)}
            <Button
              size="sm"
              variant={to === "active" ? "secondary" : "ghost"}
              icon={verbs[to].icon}
              aria-label="{verbs[to].act} tenant {t.id}"
              onclick={() => ask(to, t)}
              data-testid="tenant-status-{to}-{t.id}">{verbs[to].act}</Button
            >
          {/each}
          <Button
            size="sm"
            variant="ghost"
            icon={Lock}
            aria-label="Seal tenant {t.id}'s barrier"
            disabled={checking === t.id}
            onclick={() => void askSeal(t)}
            data-testid="tenant-seal-btn-{t.id}">Seal barrier</Button
          >
        </div>
      </li>
    {/each}
  </ul>
</section>

<ConfirmDialog
  bind:open={confirmOpen}
  title={pending === null ? "" : `${verbs[pending.kind].act}: ${pending.tenant.id}`}
  message={pending === null ? "" : consequence(pending)}
  confirmLabel={pending === null ? "Confirm" : verbs[pending.kind].act}
  danger={pending !== null && pending.kind !== "active"}
  {busy}
  onconfirm={run}
  oncancel={() => (pending = null)}
  data-testid="tenant-lifecycle-confirm"
/>
