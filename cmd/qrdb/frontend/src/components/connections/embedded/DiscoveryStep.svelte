<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  DiscoveryStep: how a raft server finds its peers (multicast, DNS SRV or
  a static list), with the one setting each method needs.
-->
<script lang="ts">
  import { Field, TextInput } from "../../ui/index.ts";
  import ChoiceCards from "./ChoiceCards.svelte";
  import type { Choice } from "./ChoiceCards.svelte";

  type Method = "multicast" | "dns" | "static";

  let {
    discovery = $bindable(),
    multicastSecret = $bindable(),
    dnsDomain = $bindable(),
    staticPeers = $bindable(),
  }: {
    discovery: Method;
    multicastSecret: string;
    dnsDomain: string;
    /** One host:port per line. */
    staticPeers: string;
  } = $props();

  const methods: readonly Choice<Method>[] = [
    {
      value: "multicast",
      label: "Multicast",
      description: "Finds peers on the local network. Peers must share a secret.",
    },
    {
      value: "dns",
      label: "DNS SRV",
      description: "Finds peers from DNS SRV records. Suits cloud deployments.",
    },
    {
      value: "static",
      label: "Static",
      description: "You list the peer addresses yourself.",
    },
  ];
</script>

<div class="flex flex-col gap-4">
  <p class="text-sm text-lichen">Choose how this server finds the other members of its raft cluster.</p>

  <ChoiceCards label="Discovery method" options={methods} columns={3} bind:value={discovery} />

  {#if discovery === "multicast"}
    <Field id="emb-multicast-secret" label="Multicast secret (optional)" hint="Only nodes with the same secret join this cluster.">
      {#snippet control(a)}
        <TextInput {...a} type="password" mono placeholder="shared-secret" bind:value={multicastSecret} />
      {/snippet}
    </Field>
  {:else if discovery === "dns"}
    <Field id="emb-dns-domain" label="DNS domain" hint={`SRV records must exist at _qrdb._tcp.${dnsDomain || "domain"}.`}>
      {#snippet control(a)}
        <TextInput {...a} mono placeholder="qrdb.internal" bind:value={dnsDomain} />
      {/snippet}
    </Field>
  {:else}
    <Field id="emb-static-peers" label="Peer addresses" hint="One host:port per line.">
      {#snippet control(a)}
        <textarea
          {...a}
          rows="4"
          class="w-full rounded-sm border border-outline bg-basalt p-2 font-mono text-sm text-bone placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris"
          placeholder={"node2.local:63001\nnode3.local:63001"}
          bind:value={staticPeers}
        ></textarea>
      {/snippet}
    </Field>
  {/if}
</div>
