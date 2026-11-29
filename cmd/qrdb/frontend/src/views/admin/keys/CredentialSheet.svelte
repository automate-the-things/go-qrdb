<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  One credential (#/keys/credentials?sheet=credential:<name>): its current
  value (masked until revealed), its versions, rotation with a grace period,
  the rotation policy, the sweep of expired versions and delete.
-->
<script lang="ts">
  import type { Client, CredentialVersionInfo } from "@qrdb/sdk";
  import { Eye, EyeOff, RotateCw, Sparkles, Trash2 } from "@lucide/svelte";
  import { untrack } from "svelte";
  import { Button, ConfirmDialog, Field, IconButton, Sheet, Skeleton, StatusDot, Table, TextInput } from "../../../components/ui/index.ts";
  import type { Column } from "../../../components/ui/types.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import CredentialPolicyForm from "./CredentialPolicyForm.svelte";

  let {
    client,
    name,
    open,
    onclose,
    ondeleted,
  }: { client: Client; name: string; open: boolean; onclose: () => void; ondeleted: () => void | Promise<void> } = $props();

  const MASK = "•••••";

  let versions = $state<CredentialVersionInfo[]>([]);
  let versionsLoading = $state(false);
  let value = $state<string | null>(null);
  let revealing = $state(false);
  /** Values per version, masked until revealed; cleared when the credential changes. */
  let revealed = $state<Record<number, string>>({});
  let revealingVersion = $state<number | null>(null);
  let rotating = $state(false);
  let rotateValue = $state("");
  let grace = $state("0");
  let rotateBusy = $state(false);
  let confirmDelete = $state(false);
  let deleteBusy = $state(false);

  const columns: Column<CredentialVersionInfo>[] = [
    { id: "version", label: "Version", numeric: true },
    { id: "state", label: "State" },
    { id: "created", label: "Created", value: (v) => when(v.createdAtUnix) },
    { id: "grace", label: "Grace until", value: (v) => when(v.graceUntilUnix) },
    { id: "value", label: "Value" },
  ];

  function when(seconds: number | undefined): string {
    return seconds === undefined || seconds === 0 ? "—" : new Date(seconds * 1000).toLocaleString();
  }

  function fail(err: unknown, fallback: string): void {
    showToast("error", err instanceof Error ? err.message : fallback);
  }

  async function loadVersions(n: string): Promise<void> {
    versionsLoading = true;
    try {
      const list = await client.credentials.listVersions(n);
      if (n === name) versions = list;
    } catch (err: unknown) {
      versions = [];
      fail(err, "The versions could not be read");
    } finally {
      versionsLoading = false;
    }
  }

  async function reveal(): Promise<void> {
    if (value !== null) {
      value = null;
      return;
    }
    revealing = true;
    try {
      value = await client.credentials.retrieve(name);
    } catch (err: unknown) {
      fail(err, "The value could not be read");
    } finally {
      revealing = false;
    }
  }

  async function revealVersion(version: number): Promise<void> {
    if (revealed[version] !== undefined) {
      const rest = { ...revealed };
      delete rest[version];
      revealed = rest;
      return;
    }
    const n = name;
    revealingVersion = version;
    try {
      const v = await client.credentials.retrieveVersion(n, version);
      if (n === name) revealed = { ...revealed, [version]: v };
    } catch (err: unknown) {
      fail(err, `Version ${version} could not be read`);
    } finally {
      revealingVersion = null;
    }
  }

  async function rotate(): Promise<void> {
    const g = Number.parseInt(grace, 10);
    rotateBusy = true;
    try {
      const res = await client.credentials.rotate(name, rotateValue, Number.isNaN(g) ? 0 : g);
      showToast("success", `Credential "${name}" rotated from version ${res.previousVersion} to ${res.newVersion}`);
      rotating = false;
      rotateValue = "";
      grace = "0";
      value = null;
      revealed = {};
      await loadVersions(name);
    } catch (err: unknown) {
      fail(err, "The credential could not be rotated");
    } finally {
      rotateBusy = false;
    }
  }

  async function sweep(): Promise<void> {
    try {
      const n = await client.credentials.gcExpired(name);
      showToast("success", `${n} expired ${n === 1 ? "version" : "versions"} removed from "${name}"`);
      await loadVersions(name);
    } catch (err: unknown) {
      fail(err, "The expired versions could not be removed");
    }
  }

  async function remove(): Promise<void> {
    deleteBusy = true;
    try {
      await client.credentials.delete(name);
      showToast("success", `Credential "${name}" deleted`);
      confirmDelete = false;
      await ondeleted();
    } catch (err: unknown) {
      fail(err, "The credential could not be deleted");
    } finally {
      deleteBusy = false;
    }
  }

  $effect(() => {
    const n = name;
    if (n === "") return;
    untrack(() => {
      value = null;
      revealed = {};
      rotating = false;
      void loadVersions(n);
    });
  });
</script>

<Sheet {open} {onclose} title={name} description="A stored credential and its versions." data-testid="credential-sheet">
  <div class="flex flex-col gap-5">
    <section class="flex flex-col gap-2">
      <div class="flex items-center justify-between">
        <h3 class="text-sm font-semibold text-bone">Current value</h3>
        <Button variant="ghost" size="sm" icon={value !== null ? EyeOff : Eye} busy={revealing} disabled={revealing} onclick={() => void reveal()} data-testid="credential-reveal">
          {value !== null ? "Hide" : "Reveal"}
        </Button>
      </div>
      <div class="rounded-sm border border-pewter bg-basalt px-3 py-2 font-mono text-xs break-all {value === null ? 'text-lichen' : 'text-bone'}" data-testid="credential-value">
        {value ?? MASK}
      </div>
    </section>

    <section class="flex flex-col gap-2">
      <h3 class="text-sm font-semibold text-bone">Versions</h3>
      {#if versionsLoading && versions.length === 0}
        <Skeleton lines={2} label="Reading the versions" />
      {:else}
        <Table {columns} rows={versions} rowkey={(v) => String(v.version)} caption="Versions of {name}" data-testid="credential-versions">
          {#snippet cell(v, col)}
            {#if col.id === "version"}
              <span data-testid="credential-version-{v.version}">{v.version}</span>
            {:else if col.id === "state"}
              <StatusDot tone={v.isCurrent ? "ok" : "neutral"} label={v.isCurrent ? "Current" : "Previous"} />
            {:else if col.id === "value"}
              <div class="flex items-center gap-1">
                <span class="font-mono text-xs break-all {revealed[v.version] === undefined ? 'text-lichen' : ''}" data-testid="credential-version-value-{v.version}">
                  {revealed[v.version] ?? MASK}
                </span>
                <IconButton
                  icon={revealed[v.version] !== undefined ? EyeOff : Eye}
                  label="{revealed[v.version] !== undefined ? 'Hide' : 'Reveal'} version {v.version}"
                  size="sm"
                  disabled={revealingVersion !== null}
                  onclick={() => void revealVersion(v.version)}
                />
              </div>
            {:else}
              {col.value?.(v) ?? ""}
            {/if}
          {/snippet}
          {#snippet empty()}
            No versions yet.
          {/snippet}
        </Table>
      {/if}
    </section>

    {#if rotating}
      <form
        class="flex flex-col gap-3"
        onsubmit={(e) => {
          e.preventDefault();
          void rotate();
        }}
        data-testid="credential-rotate-form"
      >
        <h3 class="text-sm font-semibold text-bone">Rotate</h3>
        <p class="text-sm text-lichen">The new value replaces the current one at once.</p>
        <Field label="New value" required>
          {#snippet control(c)}
            <TextInput {...c} mono autocomplete="off" bind:value={rotateValue} data-testid="credential-rotate-value" />
          {/snippet}
        </Field>
        <Field label="Grace period (seconds)" hint="How long the old value still reads; 0 wipes it at once.">
          {#snippet control(c)}
            <TextInput {...c} type="number" min="0" bind:value={grace} data-testid="credential-rotate-grace" />
          {/snippet}
        </Field>
        <div class="flex justify-end gap-2">
          <Button variant="ghost" size="sm" onclick={() => (rotating = false)}>Cancel</Button>
          <Button type="submit" variant="primary" size="sm" busy={rotateBusy} disabled={rotateBusy} data-testid="credential-rotate-submit">
            Rotate
          </Button>
        </div>
      </form>
    {/if}

    <CredentialPolicyForm {client} {name} />
  </div>

  {#snippet footer()}
    <div class="flex flex-wrap gap-2">
      <Button variant="secondary" size="sm" icon={RotateCw} disabled={rotating} onclick={() => (rotating = true)} data-testid="credential-rotate">
        Rotate
      </Button>
      <Button variant="secondary" size="sm" icon={Sparkles} onclick={() => void sweep()} data-testid="credential-gc">
        Remove expired versions
      </Button>
      <Button variant="danger" size="sm" icon={Trash2} onclick={() => (confirmDelete = true)} data-testid="credential-delete">
        Delete
      </Button>
    </div>
  {/snippet}
</Sheet>

<ConfirmDialog
  bind:open={confirmDelete}
  title="Delete credential"
  message="Delete credential {name} and all of its versions? Anything that reads it stops working."
  confirmLabel="Delete"
  busy={deleteBusy}
  onconfirm={remove}
  data-testid="credential-delete-dialog"
/>
