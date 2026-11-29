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

  TimeSeriesChart: an echarts line, area or scatter chart of one series,
  themed from the design tokens (the series colour is --series-<n>).
-->
<script lang="ts">
  import { init, use } from "echarts/core";
  import { LineChart, ScatterChart } from "echarts/charts";
  import { DataZoomComponent, GridComponent, TooltipComponent } from "echarts/components";
  import { CanvasRenderer } from "echarts/renderers";
  import type { ECharts, EChartsCoreOption } from "echarts/core";
  import { Skeleton } from "../ui/index.ts";

  use([LineChart, ScatterChart, GridComponent, TooltipComponent, DataZoomComponent, CanvasRenderer]);

  interface ChartPoint {
    timestamp: number;
    value: number;
  }

  let {
    data,
    chartType = "line",
    size = "md",
    loading = false,
    series = 1,
    label,
  }: {
    data: readonly ChartPoint[];
    chartType?: "line" | "area" | "scatter";
    size?: "sm" | "md";
    loading?: boolean;
    /** Which of the six token series colours to draw in. */
    series?: 1 | 2 | 3 | 4 | 5 | 6;
    /** The chart's accessible name. */
    label: string;
  } = $props();

  const heights = { sm: "h-50", md: "h-70" };

  let container: HTMLDivElement | undefined = $state();
  // Not reactive: the init effect both reads and writes it.
  let chart: ECharts | null = null;

  function token(name: string): string {
    return getComputedStyle(document.documentElement).getPropertyValue(name).trim();
  }

  function buildOption(): EChartsCoreOption {
    const colour = token(`--series-${series}`);
    const text = token("--lichen");
    const rule = token("--pewter");
    const scatter = chartType === "scatter";
    const axis = { color: text, fontSize: 11 };
    return {
      backgroundColor: "transparent",
      textStyle: { color: text },
      grid: { left: 48, right: 24, top: 16, bottom: 56, containLabel: false },
      xAxis: { type: "time", axisLine: { lineStyle: { color: rule } }, splitLine: { show: false }, axisLabel: axis },
      yAxis: { type: "value", axisLine: { show: false }, splitLine: { lineStyle: { color: rule } }, axisLabel: axis },
      tooltip: {
        trigger: scatter ? "item" : "axis",
        backgroundColor: token("--felt"),
        borderColor: rule,
        textStyle: { color: token("--bone"), fontSize: 12 },
      },
      dataZoom: [
        {
          type: "slider",
          bottom: 8,
          height: 20,
          borderColor: rule,
          handleStyle: { color: colour, borderColor: colour },
          textStyle: { color: text, fontSize: 10 },
        },
      ],
      series: [
        {
          type: scatter ? "scatter" : "line",
          data: data.map((p) => [p.timestamp, p.value]),
          smooth: !scatter,
          showSymbol: scatter,
          symbolSize: scatter ? 6 : 4,
          itemStyle: { color: colour },
          lineStyle: scatter ? undefined : { color: colour, width: 2 },
          areaStyle: chartType === "area" ? { color: colour, opacity: 0.2 } : undefined,
        },
      ],
    };
  }

  $effect(() => {
    const el = container;
    if (!el) return;
    chart = init(el, undefined, { renderer: "canvas" });
    chart.setOption(buildOption());
    const resize = (): void => chart?.resize();
    window.addEventListener("resize", resize);
    return () => {
      window.removeEventListener("resize", resize);
      chart?.dispose();
      chart = null;
    };
  });

  $effect(() => {
    void data;
    void chartType;
    void series;
    if (!chart || loading) return;
    chart.setOption(buildOption(), true);
  });
</script>

{#if loading}
  <div class="{heights[size]} w-full"><Skeleton lines={4} label="Loading the chart" /></div>
{:else}
  <div bind:this={container} class="{heights[size]} w-full" role="img" aria-label={label}></div>
{/if}
