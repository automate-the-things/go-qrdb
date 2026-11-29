<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  The share holders of a Shamir system barrier: the quorum (M of N), the
  holders with their claim state, enrolment from a CSR, and the rekey and
  revoke rounds. Holders claim envelopes and submit to rounds from the qrdb
  CLI or the desktop app, with keys that never enter this page.
-->
<script lang="ts">
  import type { Client, OfficerStatus } from "@qrdb/sdk";
  import { RefreshCw, UserPlus } from "@lucide/svelte";
  import { Button, EmptyState, Skeleton, StatusDot, Table } from "../../../components/ui/index.ts";
  import type { Column } from "../../../components/ui/types.ts";
  import HolderRekeyPanel from "../../../components/HolderRekeyPanel.svelte";
  import { sealStore } from "$stores/seal.svelte.ts";
  import HolderEnrolForm from "./HolderEnrolForm.svelte";
  import KeysSection from "./KeysSection.svelte";

  let { client, onrefresh }: { client: Client; onrefresh: () => Promise<void> } = $props();

  let enrolling = $state(false);
  let rekeying = $state(false);

  const columns: Column<OfficerStatus>[] = [
    { id: "username", label: "Holder", mono: true, sortable: true },
    { id: "role", label: "Role", sortable: true },
    { id: "shareIndex", label: "Share", numeric: true, sortable: true },
    {
      id: "factors",
      label: "Factors",
      value: (o) => `${(o.factors ?? []).join(", ")}${o.designated ? ` (designated: ${o.designated})` : ""}`,
    },
    {
      id: "enrolledAt",
      label: "Enrolled",
      value: (o) => (o.enrolledAt ? new Date(o.enrolledAt).toLocaleDateString() : "—"),
    },
    { id: "claim", label: "Claim status", value: (o) => claim(o) },
  ];

  function claim(o: OfficerStatus): string {
    if (o.claimedAt) return "Claimed";
    return o.sharePending ? "Pending" : "Not claimed";
  }

  const claimed = $derived(sealStore.officers.filter((o) => o.claimedAt).length);
</script>

<KeysSection
  title="Share holders"
  description="Security Officers and key custodians each hold one share of the unseal key."
  data-testid="officers-card"
>
  <div class="flex flex-wrap items-center gap-2">
    <Button
      variant="primary"
      size="sm"
      icon={UserPlus}
      onclick={() => (enrolling = !enrolling)}
      data-testid="toggle-register-officer-btn"
    >
      {enrolling ? "Cancel" : "Enrol holder"}
    </Button>
    <Button variant="secondary" size="sm" onclick={() => (rekeying = !rekeying)} data-testid="toggle-rekey-btn">
      {rekeying ? "Cancel" : "Rekey or revoke"}
    </Button>
    <Button
      variant="ghost"
      size="sm"
      icon={RefreshCw}
      disabled={sealStore.officersLoading}
      onclick={() => void onrefresh()}
      data-testid="refresh-officers-btn"
    >
      Refresh
    </Button>
  </div>

  <dl class="grid grid-cols-[max-content_1fr] gap-x-4 gap-y-1 text-sm" data-testid="officers-quorum">
    <dt class="text-lichen">Quorum</dt>
    <dd class="text-bone tabular-nums">
      {sealStore.sharesRequired} of {sealStore.sharesTotal} shares
    </dd>
    <dt class="text-lichen">Envelopes claimed</dt>
    <dd class="text-bone tabular-nums">{claimed} of {sealStore.officers.length}</dd>
  </dl>

  {#if enrolling}
    <HolderEnrolForm
      prefix="so"
      placeholder="officer-alice"
      filename="officer-cert.pem"
      register={async (req) => {
        const resp = await client.officers.registerOfficer(req);
        await onrefresh();
        return resp;
      }}
    />
  {/if}

  {#if rekeying}
    <HolderRekeyPanel
      systemScope
      submitCommand="qrdb barrier quorum submit --op rekey"
      onStartRekey={(r) =>
        client.officers.startRekey({
          domain: r.domain,
          threshold: r.threshold,
          policy: r.policy,
          ...(r.soPin === "" ? {} : { soPin: r.soPin }),
        })}
      onRevoke={(r) =>
        client.officers.revokeOfficer({
          domain: r.domain,
          username: r.username,
          ...(r.threshold > 0 ? { threshold: r.threshold } : {}),
          ...(r.soPin === "" ? {} : { soPin: r.soPin }),
        })}
    />
  {/if}

  {#if sealStore.officersLoading && sealStore.officers.length === 0}
    <div data-testid="officers-loading"><Skeleton lines={3} label="Reading the share holders" /></div>
  {:else if sealStore.officers.length === 0}
    <div data-testid="no-officers-msg">
      <EmptyState
        icon={UserPlus}
        title="No share holders enrolled"
        description="Enrol the first holder from its CSR."
        actionLabel="Enrol holder"
        onaction={() => (enrolling = true)}
      />
    </div>
  {:else}
    <Table
      {columns}
      rows={sealStore.officers}
      rowkey={(o) => o.username}
      caption="Share holders"
      data-testid="seal-manager-officers-table"
    >
      {#snippet cell(o, col)}
        {#if col.id === "claim"}
          <StatusDot tone={o.claimedAt ? "ok" : o.sharePending ? "warn" : "neutral"} label={claim(o)} />
        {:else if col.value}
          {col.value(o)}
        {:else}
          {String((o as unknown as Record<string, unknown>)[col.id] ?? "")}
        {/if}
      {/snippet}
    </Table>
  {/if}
</KeysSection>
