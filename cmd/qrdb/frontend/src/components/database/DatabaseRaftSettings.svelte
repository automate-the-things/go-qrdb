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

  DatabaseRaftSettings.svelte
  ===========================
  How a database replicates: no consensus, a local multi-node group, or a
  distributed cluster, and how its members find one another.

  The server replaces the whole Raft configuration and drops any discovery
  block (with its secret) a request leaves out, so a save starts from the
  current configuration and overwrites only the fields this form edits. A
  discovery method the database holds no block for yet asks for that block.
-->
<script lang="ts">
  import type { Client, DatabaseInfo, DatabaseRaftConfig } from "@qrdb/sdk";
  import { showToast } from "../../stores/toast.svelte.ts";
  import { Field, Select, TextInput } from "../ui/index.ts";
  import type { Option } from "../ui/index.ts";
  import SettingsSection from "./SettingsSection.svelte";
  import {
    TEXTAREA,
    errorMessage,
    intOf,
    isBlank,
    isHostPort,
    isIntAtLeast,
    splitList,
    type Outcome,
  } from "./settings-validation.ts";

  let {
    client,
    database,
    onUpdated,
  }: {
    client: Client;
    database: DatabaseInfo;
    onUpdated: (db: DatabaseInfo) => void;
  } = $props();

  const CLUSTER_MODES: readonly Option[] = [
    { value: "none", label: "None" },
    { value: "local", label: "Local" },
    { value: "distributed", label: "Distributed" },
  ];
  const DISCOVERY: readonly Option[] = [
    { value: "", label: "None" },
    { value: "static", label: "Static" },
    { value: "multicast", label: "Multicast" },
    { value: "dns", label: "DNS" },
    { value: "token", label: "Token" },
  ];

  type DiscoveryKey = "static" | "multicast" | "dns" | "token";

  let clusterMode: string = $state("none");
  let replicaId: string = $state("");
  let raftAddress: string = $state("");
  let peers: string = $state("");
  let localNodeCount: string = $state("");
  let discovery: string = $state("");
  let staticPeers: string = $state("");
  let secret: string = $state("");
  let multicastGroup: string = $state("");
  let dnsDomain: string = $state("");
  let dnsService: string = $state("");
  let tokenEndpoint: string = $state("");
  let token: string = $state("");
  let tokenClusterSize: string = $state("");
  let saving = $state(false);
  let outcome: Outcome = $state(null);

  /** Text of an optional number from the server. */
  function numText(n: number | undefined): string {
    return n === undefined ? "" : String(n);
  }

  let loadedFor: string | null = null;
  $effect(() => {
    if (database.name !== loadedFor) {
      loadedFor = database.name;
      const r = database.raft;
      clusterMode = r?.clusterMode || "none";
      replicaId = numText(r?.replicaId);
      raftAddress = r?.raftAddress ?? "";
      peers = (r?.peers ?? []).join("\n");
      localNodeCount = numText(r?.localNodeCount);
      discovery = r?.discovery ?? "";
      staticPeers = secret = multicastGroup = dnsDomain = dnsService = "";
      tokenEndpoint = token = tokenClusterSize = "";
      outcome = null;
    }
  });

  /**
   * The discovery method picked that the database holds no block for, so
   * the form collects that block; "" for none or a method already held.
   */
  let newMethod = $derived.by((): "" | DiscoveryKey => {
    if (discovery !== "static" && discovery !== "multicast" && discovery !== "dns" && discovery !== "token") {
      return "";
    }
    return database.raft?.[discovery] === undefined ? discovery : "";
  });

  let error = $derived.by((): string => {
    if (!isBlank(replicaId) && !isIntAtLeast(replicaId, 1)) {
      return "Replica ID must be a whole number of at least 1.";
    }
    const addr = raftAddress.trim();
    if (clusterMode === "distributed" && addr === "") return "A distributed cluster needs a Raft address.";
    if (addr !== "" && !isHostPort(addr)) return "Raft address must be host:port.";
    const badPeer = splitList(peers).find((p) => !isHostPort(p));
    if (badPeer !== undefined) return `Peer "${badPeer}" must be host:port.`;
    if (!isBlank(localNodeCount) && !isIntAtLeast(localNodeCount, 1)) {
      return "Local node count must be a whole number of at least 1.";
    }
    switch (newMethod) {
      case "static": {
        const list = splitList(staticPeers);
        if (list.length === 0) return "Static discovery needs at least one peer.";
        const bad = list.find((p) => !isHostPort(p));
        if (bad !== undefined) return `Static peer "${bad}" must be host:port.`;
        break;
      }
      case "multicast":
        if (secret.trim() === "") return "Multicast discovery needs a shared secret.";
        if (multicastGroup.trim() !== "" && !isHostPort(multicastGroup.trim())) {
          return "Multicast group must be host:port.";
        }
        break;
      case "dns":
        if (dnsDomain.trim() === "") return "DNS discovery needs a domain.";
        break;
      case "token":
        if (tokenEndpoint.trim() === "") return "Token discovery needs an endpoint.";
        if (token.trim() === "") return "Token discovery needs a token.";
        if (!isIntAtLeast(tokenClusterSize, 1)) return "Cluster size must be a whole number of at least 1.";
        break;
    }
    return "";
  });

  /** The discovery block built from the form for a newly picked method. */
  function newBlock(): Partial<DatabaseRaftConfig> {
    switch (newMethod) {
      case "static":
        return {
          static: {
            peers: splitList(staticPeers),
            ...(secret.trim() === "" ? {} : { sharedSecret: secret.trim() }),
          },
        };
      case "multicast":
        return {
          multicast: {
            sharedSecret: secret.trim(),
            ...(multicastGroup.trim() === "" ? {} : { multicastGroup: multicastGroup.trim() }),
          },
        };
      case "dns":
        return {
          dns: {
            domain: dnsDomain.trim(),
            ...(dnsService.trim() === "" ? {} : { service: dnsService.trim() }),
          },
        };
      case "token":
        return {
          token: { endpoint: tokenEndpoint.trim(), token: token.trim(), clusterSize: intOf(tokenClusterSize) },
        };
      default:
        return {};
    }
  }

  async function save(): Promise<void> {
    outcome = null;
    const peerList = splitList(peers);
    const {
      replicaId: _replicaId,
      raftAddress: _raftAddress,
      peers: _peers,
      localNodeCount: _localNodeCount,
      discovery: _discovery,
      ...unedited
    } = database.raft ?? { clusterMode: "" };
    const raft: DatabaseRaftConfig = {
      ...unedited,
      ...newBlock(),
      clusterMode,
      ...(isBlank(replicaId) ? {} : { replicaId: intOf(replicaId) }),
      ...(raftAddress.trim() === "" ? {} : { raftAddress: raftAddress.trim() }),
      ...(peerList.length === 0 ? {} : { peers: peerList }),
      ...(isBlank(localNodeCount) ? {} : { localNodeCount: intOf(localNodeCount) }),
      ...(discovery === "" ? {} : { discovery }),
    };
    try {
      saving = true;
      onUpdated(await client.database.updateRaft(database.name, raft));
      outcome = { kind: "success", message: "Raft configuration saved." };
      showToast("success", "Raft configuration saved");
    } catch (err: unknown) {
      const msg = errorMessage(err, "Failed to update Raft configuration");
      outcome = { kind: "error", message: msg };
      showToast("error", msg);
    } finally {
      saving = false;
    }
  }
</script>

<SettingsSection
  testid="db-settings-raft"
  title="Raft consensus"
  description="How this database replicates: no consensus, a local multi-node group, or a distributed cluster."
  saveLabel="Save Raft configuration"
  {error}
  {saving}
  {outcome}
  onsave={save}
>
  <div class="grid grid-cols-1 gap-3 md:grid-cols-3">
    <Field label="Cluster mode">
      {#snippet control(a)}<Select {...a} size="sm" options={CLUSTER_MODES} bind:value={clusterMode} disabled={saving} />{/snippet}
    </Field>
    <Field label="Replica ID">
      {#snippet control(a)}<TextInput {...a} size="sm" type="number" min="1" mono bind:value={replicaId} disabled={saving} />{/snippet}
    </Field>
    <Field label="Raft address">
      {#snippet control(a)}<TextInput {...a} size="sm" mono placeholder="10.0.0.1:7000" bind:value={raftAddress} disabled={saving} />{/snippet}
    </Field>
    <Field label="Local node count">
      {#snippet control(a)}<TextInput {...a} size="sm" type="number" min="1" mono bind:value={localNodeCount} disabled={saving} />{/snippet}
    </Field>
    <Field label="Discovery">
      {#snippet control(a)}<Select {...a} size="sm" options={DISCOVERY} bind:value={discovery} disabled={saving} />{/snippet}
    </Field>
    <div class="md:col-span-3">
      <Field label="Peers" hint="host:port, one per line">
        {#snippet control(a)}<textarea {...a} class={TEXTAREA} rows="2" bind:value={peers} disabled={saving}></textarea>{/snippet}
      </Field>
    </div>
    {#if newMethod === "static"}
      <div class="md:col-span-2">
        <Field label="Static peers" hint="host:port, one per line">
          {#snippet control(a)}<textarea {...a} class={TEXTAREA} rows="2" bind:value={staticPeers} disabled={saving}></textarea>{/snippet}
        </Field>
      </div>
    {/if}
    {#if newMethod === "static" || newMethod === "multicast"}
      <Field label="Shared secret">
        {#snippet control(a)}<TextInput {...a} size="sm" type="password" autocomplete="new-password" bind:value={secret} disabled={saving} />{/snippet}
      </Field>
    {/if}
    {#if newMethod === "multicast"}
      <Field label="Multicast group" hint="host:port">
        {#snippet control(a)}<TextInput {...a} size="sm" mono bind:value={multicastGroup} disabled={saving} />{/snippet}
      </Field>
    {/if}
    {#if newMethod === "dns"}
      <Field label="DNS domain">
        {#snippet control(a)}<TextInput {...a} size="sm" mono bind:value={dnsDomain} disabled={saving} />{/snippet}
      </Field>
      <Field label="SRV service">
        {#snippet control(a)}<TextInput {...a} size="sm" mono bind:value={dnsService} disabled={saving} />{/snippet}
      </Field>
    {/if}
    {#if newMethod === "token"}
      <Field label="Discovery endpoint">
        {#snippet control(a)}<TextInput {...a} size="sm" mono bind:value={tokenEndpoint} disabled={saving} />{/snippet}
      </Field>
      <Field label="Bootstrap token">
        {#snippet control(a)}<TextInput {...a} size="sm" type="password" autocomplete="off" bind:value={token} disabled={saving} />{/snippet}
      </Field>
      <Field label="Cluster size">
        {#snippet control(a)}<TextInput {...a} size="sm" type="number" min="1" mono bind:value={tokenClusterSize} disabled={saving} />{/snippet}
      </Field>
    {/if}
  </div>
</SettingsSection>
