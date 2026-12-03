<!--
  Copyright 2026 Jeremy Hahn
  SPDX-License-Identifier: Apache-2.0

  A line chart of one metric over the scrapes taken while the page is open.
  Plain SVG on the tokens; the points are (time, value) pairs.
-->
<script lang="ts">
  let {
    points,
    label,
  }: {
    points: readonly { readonly t: number; readonly v: number }[];
    /** The chart's accessible name. */
    label: string;
  } = $props();

  const W = 480;
  const H = 120;
  const PAD = 4;

  let finite = $derived(points.filter((p) => Number.isFinite(p.v)));
  let path = $derived.by(() => {
    if (finite.length < 2) return "";
    const t0 = finite[0]!.t;
    const t1 = finite[finite.length - 1]!.t;
    let lo = Infinity;
    let hi = -Infinity;
    for (const p of finite) {
      lo = Math.min(lo, p.v);
      hi = Math.max(hi, p.v);
    }
    const span = hi - lo || 1;
    const dt = t1 - t0 || 1;
    return finite
      .map((p, i) => {
        const x = PAD + ((p.t - t0) / dt) * (W - 2 * PAD);
        const y = H - PAD - ((p.v - lo) / span) * (H - 2 * PAD);
        return `${i === 0 ? "M" : "L"}${x.toFixed(1)},${y.toFixed(1)}`;
      })
      .join(" ");
  });
  let last = $derived(finite.length > 0 ? finite[finite.length - 1]!.v : null);
</script>

<figure class="flex flex-col gap-1" data-testid="metric-chart">
  {#if path === ""}
    <p class="py-6 text-center text-sm text-lichen" data-testid="metric-chart-waiting">
      Collecting samples. The chart draws after the second scrape.
    </p>
  {:else}
    <svg
      viewBox="0 0 {W} {H}"
      role="img"
      aria-label={label}
      class="h-32 w-full rounded border border-pewter bg-basalt"
      preserveAspectRatio="none"
    >
      <path
        d={path}
        fill="none"
        class="stroke-verdigris"
        stroke-width="1.5"
        vector-effect="non-scaling-stroke"
      />
    </svg>
  {/if}
  <figcaption class="text-xs text-lichen tabular">
    {finite.length} samples{#if last !== null}, latest {last}{/if}
  </figcaption>
</figure>
