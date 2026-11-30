<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  Cluster (#/cluster): the raft members of every shard on this node, the
  joins waiting for an operator, and the node keyspace's compaction policy.
  Each section owns its sheets (?sheet=...); see the section files.
-->
<script lang="ts">
  import type { Client } from "@qrdb/sdk";
  import JoinSection from "./JoinSection.svelte";
  import MembersSection from "./MembersSection.svelte";
  import NodeCompactionSection from "./NodeCompactionSection.svelte";

  let { client }: { client: Client } = $props();
</script>

<div class="flex flex-col gap-8" data-testid="cluster-page">
  <header>
    <h1 class="text-2xl font-semibold">Cluster</h1>
    <p class="text-sm text-lichen">Who is in each shard, who may join, and how the node keyspace is compacted.</p>
  </header>

  <MembersSection {client} />
  <JoinSection {client} />
  <NodeCompactionSection {client} />
</div>
