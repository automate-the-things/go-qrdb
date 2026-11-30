<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Home's system summary: health, seal state, quorum, run mode and node,
  then the capabilities this node serves.
-->
<script lang="ts">
  import { StatusDot } from "../../components/ui/index.ts";
  import type { Tone } from "../../components/ui/index.ts";
  import { capabilityList, type HomeData } from "./homeData.ts";

  let { data, raft }: { data: HomeData; raft: boolean } = $props();

  let healthTone = $derived<Tone>(data.health.status === "ok" ? "ok" : "danger");

  let seal = $derived.by<{ tone: Tone; label: string }>(() => {
    const s = data.seal;
    if (s === null) return { tone: "neutral", label: "Unknown" };
    if (!s.initialized) return { tone: "warn", label: "Not configured" };
    if (s.sealed) {
      if (s.strategy === "shamir" && s.sharesRequired > 0) {
        return { tone: "warn", label: `Sealed, ${s.sharesProvided} of ${s.sharesRequired} shares` };
      }
      return { tone: "danger", label: "Sealed" };
    }
    return { tone: "ok", label: "Unsealed" };
  });

  let quorum = $derived.by<{ tone: Tone; label: string }>(() => {
    if (!raft) return { tone: "neutral", label: "Not applicable (standalone)" };
    const q = data.quorum;
    if (q === null) return { tone: "neutral", label: "Unknown" };
    if (q.total === 0) return { tone: "neutral", label: "No shards" };
    return q.led === q.total
      ? { tone: "ok", label: `In quorum, ${q.total} of ${q.total} shards led` }
      : { tone: "danger", label: `${q.led} of ${q.total} shards led` };
  });

  let caps = $derived(capabilityList(data.capabilities));
</script>

<section
  aria-labelledby="system-title"
  class="rounded-lg border border-pewter bg-felt"
  data-testid="home-summary"
>
  <h2 id="system-title" class="border-b border-pewter px-4 py-3 text-base font-medium">System</h2>
  <dl class="grid grid-cols-1 gap-x-6 gap-y-3 px-4 py-4 text-sm sm:grid-cols-2">
    <div data-testid="home-health">
      <dt class="text-lichen">Health</dt>
      <dd><StatusDot tone={healthTone} label={data.health.status} /></dd>
    </div>
    <div data-testid="home-seal">
      <dt class="text-lichen">Seal</dt>
      <dd><StatusDot tone={seal.tone} label={seal.label} /></dd>
    </div>
    <div data-testid="home-quorum">
      <dt class="text-lichen">Quorum</dt>
      <dd><StatusDot tone={quorum.tone} label={quorum.label} /></dd>
    </div>
    <div data-testid="home-mode">
      <dt class="text-lichen">Run mode</dt>
      <dd>
        {raft ? "Raft cluster" : "Standalone"}, node
        <span class="font-mono">{data.status.nodeId}</span>
        {#if data.status.isLeader}(leader){/if}
      </dd>
    </div>
    <div data-testid="home-address">
      <dt class="text-lichen">Raft address</dt>
      <dd class="font-mono">{data.status.raftAddress || "None"}</dd>
    </div>
    <div data-testid="home-shards">
      <dt class="text-lichen">Shards on this node</dt>
      <dd class="tabular">
        {data.status.shardCount}{#if data.status.isDraining}, draining{/if}
      </dd>
    </div>
    {#if data.status.version}
      <div data-testid="home-version">
        <dt class="text-lichen">Version</dt>
        <dd class="font-mono">{data.status.version}</dd>
      </div>
    {/if}
  </dl>
  <div class="border-t border-pewter px-4 py-3">
    <h3 class="mb-2 text-sm font-medium">Capabilities</h3>
    <ul class="flex flex-wrap gap-x-4 gap-y-2 text-sm" data-testid="home-capabilities">
      {#each caps as cap (cap.name)}
        <li data-testid="home-capability" data-enabled={cap.enabled}>
          <StatusDot
            tone={cap.enabled ? "ok" : "neutral"}
            label="{cap.name}{cap.enabled ? '' : ' (off)'}"
          />
        </li>
      {/each}
    </ul>
  </div>
</section>
