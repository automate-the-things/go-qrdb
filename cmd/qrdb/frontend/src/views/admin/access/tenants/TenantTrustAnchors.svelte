<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantTrustAnchors: the CAs that may vouch for this tenant's users'
  bring-your-own login certificates, and no other tenant's.
-->
<script lang="ts">
  import type { Client, TrustAnchor } from "@qrdb/sdk";
  import { onMount } from "svelte";
  import { Trash2 } from "@lucide/svelte";
  import { Button, ConfirmDialog, Field, IconButton, Skeleton, Table, type Column } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";
  import PemInput from "../PemInput.svelte";

  let { client, tenantId }: { client: Client; tenantId: string } = $props();

  let anchors: TrustAnchor[] = $state([]);
  let loading = $state(true);
  let loadError = $state("");
  let pem = $state("");
  let pemError = $state("");
  let adding = $state(false);
  let removing = $state("");
  let confirmTarget: TrustAnchor | null = $state(null);
  let confirmOpen = $state(false);

  const columns: readonly Column<TrustAnchor>[] = [
    { id: "subject", label: "Subject", sortable: true },
    { id: "fingerprint", label: "Fingerprint", mono: true },
    { id: "notAfter", label: "Expires", sortable: true },
    { id: "actions", label: "", width: "w-12" },
  ];

  async function load(): Promise<void> {
    loading = true;
    loadError = "";
    try {
      anchors = [...(await client.tenants.listTrustAnchors(tenantId)).anchors];
    } catch (err: unknown) {
      loadError = errorText(err, "The trust anchors did not load. Check the connection and refresh.");
    } finally {
      loading = false;
    }
  }

  async function add(): Promise<void> {
    if (pem.trim() === "") {
      pemError = "Paste at least one CA certificate in PEM.";
      return;
    }
    adding = true;
    try {
      anchors = [...(await client.tenants.addTrustAnchors(tenantId, pem.trim())).anchors];
      loadError = "";
      pem = "";
      showToast("success", `Trust anchors added to tenant ${tenantId}.`);
    } catch (err: unknown) {
      showToast("error", errorText(err, "The trust anchors were not added. Check the PEM and try again."));
    } finally {
      adding = false;
    }
  }

  async function remove(): Promise<void> {
    const a = confirmTarget;
    if (!a) return;
    removing = a.fingerprint;
    try {
      await client.tenants.removeTrustAnchor(tenantId, a.fingerprint);
      anchors = anchors.filter((x) => x.fingerprint !== a.fingerprint);
      showToast("success", "Trust anchor removed.");
    } catch (err: unknown) {
      showToast("error", errorText(err, "The trust anchor was not removed. Try again."));
    } finally {
      removing = "";
      confirmOpen = false;
      confirmTarget = null;
    }
  }

  onMount(() => void load());
</script>

<Panel
  title="Trust anchors"
  description="CAs that may vouch for this tenant's users' own login certificates."
  data-testid="tenant-trust-anchors"
>
  <div class="flex flex-col gap-4">
    {#if loading}
      <Skeleton lines={3} />
    {:else if loadError}
      <p class="text-sm text-wax" role="alert" data-testid="trust-anchors-error">{loadError}</p>
    {:else}
      <Table {columns} rows={anchors} rowkey={(a) => a.fingerprint} caption="Trust anchors" data-testid="trust-anchors-table">
        {#snippet cell(a, col)}
          {#if col.id === "actions"}
            <IconButton
              icon={Trash2}
              label="Remove trust anchor {a.subject}"
              disabled={removing === a.fingerprint}
              data-testid="remove-trust-anchor-{a.fingerprint}"
              onclick={() => {
                confirmTarget = a;
                confirmOpen = true;
              }}
            />
          {:else if col.id === "fingerprint"}
            {a.fingerprint}
          {:else if col.id === "notAfter"}
            {a.notAfter}
          {:else}
            {a.subject}
          {/if}
        {/snippet}
        {#snippet empty()}No trust anchors. Users of this tenant log in with certificates the server issues.{/snippet}
      </Table>
    {/if}

    <Field label="Add CA certificates" hint="Paste one or more PEM certificates." error={pemError}>
      {#snippet control(a)}
        <PemInput {...a} bind:value={pem} oninput={() => (pemError = "")} data-testid="add-trust-anchors-input" />
      {/snippet}
    </Field>
    <div class="flex justify-end">
      <Button variant="primary" busy={adding} disabled={pem.trim() === ""} onclick={() => void add()} data-testid="add-trust-anchors-btn">
        Add trust anchors
      </Button>
    </div>
  </div>
</Panel>

{#if confirmTarget}
  <ConfirmDialog
    bind:open={confirmOpen}
    title="Remove trust anchor"
    message="Remove {confirmTarget.subject}. Users whose certificates it signed can no longer log in."
    confirmLabel="Remove trust anchor"
    danger
    busy={removing !== ""}
    onconfirm={remove}
    data-testid="remove-trust-anchor-confirm"
  />
{/if}
