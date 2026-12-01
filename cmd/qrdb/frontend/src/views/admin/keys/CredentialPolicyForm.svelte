<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  A credential's rotation policy: whether the server rotates it on a
  schedule, the interval (a Go duration such as 720h) and how many old
  versions it keeps.
-->
<script lang="ts">
  import type { Client, CredentialRotationPolicy } from "@qrdb/sdk";
  import { untrack } from "svelte";
  import { Button, Field, TextInput, Toggle } from "../../../components/ui/index.ts";
  import { showToast } from "$stores/toast.svelte.ts";
  import KeysNotice from "./KeysNotice.svelte";

  let { client, name }: { client: Client; name: string } = $props();

  let policy = $state<CredentialRotationPolicy | null>(null);
  let enabled = $state(false);
  let interval = $state("720h");
  let retain = $state("2");
  let loading = $state(false);
  let unavailable = $state(false);
  let loadError = $state("");
  let busy = $state(false);

  function statusOf(err: unknown): number | undefined {
    return (err as { statusCode?: number } | null)?.statusCode;
  }

  /**
   * The latest load request. A completion of any older one (the user moved
   * to another credential while it ran) changes nothing.
   */
  let generation = 0;

  async function load(n: string): Promise<void> {
    const gen = ++generation;
    loading = true;
    loadError = "";
    unavailable = false;
    policy = null;
    enabled = false;
    interval = "720h";
    retain = "2";
    try {
      const p = await client.credentials.rotationPolicy(n);
      if (gen !== generation) return;
      policy = p;
      enabled = p.enabled;
      interval = p.interval;
      retain = String(p.retainVersions);
    } catch (err: unknown) {
      if (gen !== generation) return;
      policy = null;
      if (err instanceof Error && (err.name === "NotImplementedError" || statusOf(err) === 501)) unavailable = true;
      else if (statusOf(err) !== 404) loadError = err instanceof Error ? err.message : "The rotation policy could not be read";
    } finally {
      if (gen === generation) loading = false;
    }
  }

  async function save(): Promise<void> {
    if (loading) return;
    const n = name;
    const gen = generation;
    const r = Number.parseInt(retain, 10);
    if (!Number.isInteger(r) || r < 1) {
      showToast("warning", "Keep at least 1 version.");
      return;
    }
    if (interval.trim() === "") {
      showToast("warning", "Enter an interval, such as 720h.");
      return;
    }
    busy = true;
    try {
      await client.credentials.setRotationPolicy({ name: n, enabled, interval: interval.trim(), retainVersions: r });
      showToast("success", `Rotation policy of "${n}" saved`);
      if (gen === generation) await load(n);
    } catch (err: unknown) {
      showToast("error", err instanceof Error ? err.message : "The rotation policy could not be saved");
    } finally {
      busy = false;
    }
  }

  $effect(() => {
    const n = name;
    if (n !== "") untrack(() => void load(n));
  });
</script>

<section class="flex flex-col gap-3" data-testid="credential-policy">
  <h3 class="text-sm font-semibold text-bone">Rotation policy</h3>
  {#if unavailable}
    <KeysNotice tone="info">This client cannot read the rotation policy. Use the web console or the qrdb CLI.</KeysNotice>
  {:else if loadError !== ""}
    <KeysNotice tone="danger">{loadError}. Close the credential and open it again.</KeysNotice>
  {:else if !loading}
    {#if policy?.nextRotation}
      <p class="text-sm text-lichen">Next rotation {new Date(policy.nextRotation).toLocaleString()}.</p>
    {/if}
    <form
      class="flex flex-col gap-3"
      onsubmit={(e) => {
        e.preventDefault();
        void save();
      }}
    >
      <Toggle bind:checked={enabled} label="Rotate on a schedule" data-testid="credential-policy-enabled" />
      <div class="grid grid-cols-2 gap-3">
        <Field label="Interval" hint="A duration, such as 720h.">
          {#snippet control(c)}
            <TextInput {...c} mono autocomplete="off" bind:value={interval} data-testid="credential-policy-interval" />
          {/snippet}
        </Field>
        <Field label="Versions kept">
          {#snippet control(c)}
            <TextInput {...c} type="number" min="1" bind:value={retain} data-testid="credential-policy-retain" />
          {/snippet}
        </Field>
      </div>
      <div>
        <Button type="submit" variant="secondary" size="sm" {busy} disabled={busy || loading} data-testid="credential-policy-save">
          Save policy
        </Button>
      </div>
    </form>
  {/if}
</section>
