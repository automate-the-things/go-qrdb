<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.

  DatabaseEtcdSettings.svelte
  ===========================
  The database's etcd v3 wire protocol listener: on or off, the address it
  binds and the client URLs it advertises.

  The recorded setting is always shown, labelled "configured" when on: no
  API reports whether a listener is serving it. The edit controls show only
  where the server can serve etcd: a raft server, a database on the raft
  backend, and a binary with etcd compiled in (capabilities `etcd`). A
  refused or failed capabilities call counts as no: the edit controls stay
  off and the call's error is shown. Otherwise the section names the first
  condition that fails.
-->
<script lang="ts">
  import { onMount } from "svelte";
  import type { Client, DatabaseEtcdProtocolInfo, DatabaseInfo } from "@qrdb/sdk";
  import { connManagerStore } from "../../stores/connection-manager.svelte.ts";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { Field, TextInput, Toggle } from "../ui/index.ts";
  import SettingsSection from "./SettingsSection.svelte";
  import { errorMessage, isHostPort, isHttpUrl, splitList, type Outcome } from "./settings-validation.ts";

  let {
    client,
    database,
    onUpdated,
  }: {
    client: Client;
    database: DatabaseInfo;
    onUpdated: (db: DatabaseInfo) => void;
  } = $props();

  let enabled = $state(false);
  let listenAddr = $state("");
  let advertise = $state("");
  let saving = $state(false);
  let outcome: Outcome = $state(null);

  /** Whether the binary serves etcd; null until capabilities answer. */
  let etcdCompiled: boolean | null = $state(null);
  /** The capabilities call's error, or "" when it answered. */
  let capabilitiesError = $state("");

  onMount(() => {
    client.admin
      .capabilities()
      .then((caps) => {
        etcdCompiled = caps.etcd === true;
      })
      .catch((err: unknown) => {
        capabilitiesError = errorMessage(err, "the capabilities call failed");
        etcdCompiled = false;
      });
  });

  /** The first condition that keeps the edit controls away, or "". */
  let offReason = $derived.by((): string => {
    if (connManagerStore.activeServerMode !== "raft") return "standalone node";
    if (database.backend !== "raft") return "the database's backend is not raft";
    if (capabilitiesError !== "") return `the server's capabilities could not be read: ${capabilitiesError}`;
    if (etcdCompiled === false) return "etcd is not compiled into this server";
    return "";
  });

  let editable = $derived(offReason === "" && etcdCompiled !== null);

  let recorded = $derived(database.protocol?.etcd);
  let recordedUrls = $derived(recorded?.advertiseClientUrls ?? []);

  let loadedFor: string | null = null;
  $effect(() => {
    if (database.name !== loadedFor) {
      loadedFor = database.name;
      const e = database.protocol?.etcd;
      enabled = e?.enabled ?? false;
      listenAddr = e?.listenAddr ?? "";
      advertise = (e?.advertiseClientUrls ?? []).join(", ");
      outcome = null;
    }
  });

  let error = $derived.by((): string => {
    if (!enabled) return "";
    const addr = listenAddr.trim();
    if (addr === "") return "Listen address is required.";
    if (!isHostPort(addr)) return "Listen address must be host:port.";
    if (splitList(advertise).some((u) => !isHttpUrl(u))) return "Each advertised client URL must be an http:// or https:// URL.";
    return "";
  });

  async function save(): Promise<void> {
    outcome = null;
    const urls = splitList(advertise);
    const etcd: DatabaseEtcdProtocolInfo = {
      enabled,
      listenAddr: enabled ? listenAddr.trim() : "",
      ...(enabled && urls.length > 0 ? { advertiseClientUrls: urls } : {}),
    };
    try {
      saving = true;
      onUpdated(await client.database.updateEtcd(database.name, etcd));
      const msg = enabled ? "etcd listener saved." : "etcd listener turned off.";
      outcome = { kind: "success", message: msg };
      showToast("success", msg);
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update the etcd listener");
      outcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      saving = false;
    }
  }
</script>

{#snippet recordedState()}
  <div class="space-y-1 text-sm" data-testid="db-etcd-recorded">
    <p class="text-bone">
      <span data-testid="db-etcd-state">etcd: {recorded?.enabled === true ? "configured" : "off"}</span>
    </p>
    {#if recorded?.enabled === true}
      <p class="text-xs text-lichen" data-testid="db-etcd-note">
        Recorded setting. This page does not report whether the listener is running.
      </p>
      <p class="text-lichen">
        Listen address: <span class="font-mono text-bone" data-testid="db-etcd-listen-addr">{recorded.listenAddr || "none"}</span>
      </p>
      <p class="text-lichen">
        Advertised client URLs:
        <span class="font-mono text-bone" data-testid="db-etcd-advertise">{recordedUrls.length > 0 ? recordedUrls.join(", ") : "none"}</span>
      </p>
    {/if}
    {#if offReason !== ""}
      <p class="text-xs text-lichen" data-testid="db-etcd-off-reason">Not available: {offReason}.</p>
    {/if}
    {#if capabilitiesError !== ""}
      <p class="text-xs text-wax-fg" role="alert" data-testid="db-etcd-capabilities-error">{capabilitiesError}</p>
    {/if}
  </div>
{/snippet}

{#if editable}
  <SettingsSection
    testid="db-settings-etcd"
    title="etcd listener"
    description="Serve this database over the etcd v3 wire protocol."
    saveLabel="Save etcd listener"
    {error}
    {saving}
    {outcome}
    onsave={save}
  >
    {@render recordedState()}
    <Toggle label="etcd v3 protocol" bind:checked={enabled} disabled={saving} data-testid="db-settings-etcd-enabled" />
    {#if enabled}
      <div class="grid grid-cols-1 gap-3 md:grid-cols-2">
        <Field label="Listen address">
          {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="0.0.0.0:2379" bind:value={listenAddr} disabled={saving} />{/snippet}
        </Field>
        <Field label="Advertised client URLs" hint="Comma-separated; optional.">
          {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="https://db.example.com:2379" bind:value={advertise} disabled={saving} />{/snippet}
        </Field>
      </div>
    {/if}
  </SettingsSection>
{:else}
  <SettingsSection testid="db-settings-etcd" title="etcd listener" description="Serve this database over the etcd v3 wire protocol.">
    {@render recordedState()}
  </SettingsSection>
{/if}
