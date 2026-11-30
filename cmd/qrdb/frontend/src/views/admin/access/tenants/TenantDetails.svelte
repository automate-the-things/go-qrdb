<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  TenantDetails: a tenant's name, isolation type, description and metadata.
  Metadata is edited as a JSON object of string values and sent only when
  the text changed: the update replaces the whole map.
-->
<script lang="ts">
  import type { Client, TenantInfo, TenantIsolationType } from "@qrdb/sdk";
  import { TransportError } from "@qrdb/sdk";
  import { Button, Field, Select, TextInput, type Option } from "../../../../components/ui";
  import { showToast } from "$stores/toast.svelte.ts";
  import { errorText } from "../../tenantDefault.ts";
  import Panel from "../Panel.svelte";
  import PemInput from "../PemInput.svelte";

  let {
    client,
    tenant,
    onsaved,
  }: { client: Client; tenant: TenantInfo; onsaved: (t: TenantInfo) => void } = $props();

  const isolationOptions: Option<TenantIsolationType>[] = [
    { value: "prefix", label: "Prefix: a key prefix in the shared store" },
    { value: "barrier", label: "Barrier: a prefix plus its own encryption barrier" },
    { value: "volume", label: "Volume: its own data root from a volume pool" },
    { value: "raft", label: "Raft: its own Raft group per database" },
  ];

  // The sheet re-mounts this section when the tenant changes, so the initial value is the one to edit.
  const t0: TenantInfo = (() => tenant)();
  let name = $state(t0.name);
  let isolationType: TenantIsolationType = $state(t0.isolationType ?? "prefix");
  let description = $state(t0.description ?? "");
  // The update replaces the whole metadata map, so the text round-trips it
  // exactly (JSON, no trimming) and is sent only when the operator edited it.
  const metadataText0 = formatMetadata(t0.metadata);
  let metadataText = $state(metadataText0);
  let metadataError = $state("");
  let saving = $state(false);

  function formatMetadata(m: Readonly<Record<string, string>> | undefined): string {
    return JSON.stringify(m ?? {}, null, 2);
  }

  /** Parses a JSON object of string values; returns null and sets the error otherwise. */
  function parseMetadata(text: string): Record<string, string> | null {
    let parsed: unknown;
    try {
      parsed = JSON.parse(text);
    } catch {
      metadataError = 'Write the metadata as a JSON object, such as {"team": "ops"}.';
      return null;
    }
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      metadataError = 'Write the metadata as a JSON object, such as {"team": "ops"}.';
      return null;
    }
    const out: Record<string, string> = {};
    for (const [k, v] of Object.entries(parsed)) {
      if (typeof v !== "string") {
        metadataError = `Every metadata value is a string: "${k}" is not.`;
        return null;
      }
      out[k] = v;
    }
    return out;
  }

  async function save(e: SubmitEvent): Promise<void> {
    e.preventDefault();
    metadataError = "";
    let metadata: Record<string, string> | null = null;
    if (metadataText !== metadataText0) {
      metadata = parseMetadata(metadataText);
      if (metadata === null) return;
    }
    saving = true;
    try {
      const trimmed = name.trim();
      const resp = await client.tenants.update(tenant.id, {
        ...(trimmed ? { name: trimmed } : {}),
        isolationType,
        description: description.trim(),
        ...(metadata !== null ? { metadata } : {}),
      });
      showToast("success", `Tenant ${tenant.id} saved.`);
      onsaved(resp.tenant);
    } catch (err: unknown) {
      if (err instanceof TransportError && err.statusCode === 409) {
        showToast("error", "The isolation type cannot change: the tenant already holds data.");
      } else {
        showToast("error", errorText(err, "The tenant was not saved. Check the connection and try again."));
      }
    } finally {
      saving = false;
    }
  }
</script>

<Panel title="Details" description="The tenant's name, isolation and the notes operators keep on it." data-testid="tenant-details">
  <form novalidate class="flex flex-col gap-3" onsubmit={(e) => void save(e)}>
    <Field label="Name">
      {#snippet control(a)}
        <TextInput {...a} bind:value={name} data-testid="tenant-name-input" />
      {/snippet}
    </Field>
    <Field label="Isolation type" hint="It can change only while the tenant holds no data.">
      {#snippet control(a)}
        <Select {...a} bind:value={isolationType} options={isolationOptions} data-testid="tenant-isolation-select" />
      {/snippet}
    </Field>
    <Field label="Description">
      {#snippet control(a)}
        <TextInput {...a} bind:value={description} data-testid="tenant-description-input" />
      {/snippet}
    </Field>
    <Field label="Metadata" hint={'A JSON object of string values, such as {"team": "ops"}. Saved only when changed.'} error={metadataError}>
      {#snippet control(a)}
        <PemInput {...a} rows={4} bind:value={metadataText} data-testid="tenant-metadata-input" />
      {/snippet}
    </Field>
    <div class="flex justify-end">
      <Button variant="primary" type="submit" busy={saving} data-testid="save-tenant-info-btn">Save details</Button>
    </div>
  </form>
</Panel>
