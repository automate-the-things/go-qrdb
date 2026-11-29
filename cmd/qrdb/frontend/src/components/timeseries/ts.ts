// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Shared helpers of the time series page and its sections.

import type { Client, TSDataPoint, TSTag } from "@qrdb/sdk";
import type { Option } from "../ui/index.ts";

export type TimeSeriesClient = NonNullable<Client["timeSeries"]>;

/** The write sheet. */
export const WRITE_SHEET = "ts-write";
/** The selected metric: ?sheet=ts-metric-<metric>. */
export const METRIC_SHEET = "ts-metric-";
/** A data point: ?sheet=ts-point-<metric>/<timestamp ns>. */
export const POINT_SHEET = "ts-point-";

export interface TimeSeriesRow {
  metric: string;
  timestampNs: number;
  value: number;
  tags: readonly TSTag[];
}

/** AggFunc names, indexed by their numeric value (SDK AggFunc 0..8). */
export const AGG_FUNC_NAMES = ["None", "Avg", "Sum", "Min", "Max", "Count", "Percentile", "First", "Last"] as const;

// The AggFunc values every transport accepts: the REST handler's aggFuncMap
// (pkg/api/rest/handlers_timeseries.go) knows avg, sum, min, max, count and
// percentile only, so the menus offer those (First and Last would be a 400).
const SUPPORTED_AGG_FUNCS: readonly number[] = [1, 2, 3, 4, 5, 6];

/** The aggregate section always needs a function. */
export const AGG_OPTIONS: readonly Option[] = SUPPORTED_AGG_FUNCS.map((fn) => ({
  value: String(fn),
  label: AGG_FUNC_NAMES[fn] ?? String(fn),
}));

/** Rich query and retention may also run without one (0, "None"). */
export const OPTIONAL_AGG_OPTIONS: readonly Option[] = [{ value: "0", label: "None" }, ...AGG_OPTIONS];

export function aggName(fn: number): string {
  return AGG_FUNC_NAMES[fn] ?? String(fn);
}

export function formatTimestamp(ms: number): string {
  return new Date(ms).toLocaleString();
}

export function formatTags(tags: readonly TSTag[] | undefined): string {
  if (!tags || tags.length === 0) return "";
  return tags.map((t) => `${t.key}=${t.value}`).join(", ");
}

export function toDateTimeLocal(ms: number): string {
  const d = new Date(ms);
  const pad = (n: number): string => String(n).padStart(2, "0");
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

export function fromDateTimeLocal(s: string): number {
  return new Date(s).getTime();
}

/** Parses "k=v,k=v" tag pairs; pairs without a key are dropped. */
export function parseTags(raw: string): TSTag[] {
  const tags: TSTag[] = [];
  if (raw.trim() === "") return tags;
  for (const pair of raw.split(",")) {
    const idx = pair.indexOf("=");
    if (idx <= 0) continue;
    const key = pair.substring(0, idx).trim();
    const value = pair.substring(idx + 1).trim();
    if (key !== "") tags.push({ key, value });
  }
  return tags;
}

const DURATION_UNITS: { suffix: string; label: string; ns: number }[] = [
  { suffix: "d", label: "days", ns: 86_400_000_000_000 },
  { suffix: "h", label: "hours", ns: 3_600_000_000_000 },
  { suffix: "m", label: "minutes", ns: 60_000_000_000 },
  { suffix: "s", label: "seconds", ns: 1_000_000_000 },
  { suffix: "ms", label: "milliseconds", ns: 1_000_000 },
];

/**
 * Parses a duration such as "90s", "5m", "2h", "7d", "250ms" or a bare
 * number of nanoseconds. Returns null when empty or invalid.
 */
export function parseDurationNs(raw: string): number | null {
  const s = raw.trim();
  if (s === "") return null;
  const m = /^(\d+(?:\.\d+)?)\s*(ns|ms|s|m|h|d)?$/.exec(s);
  if (m === null) return null;
  const n = parseFloat(m[1] ?? "");
  const unit = m[2] ?? "ns";
  if (unit === "ns") return Math.round(n);
  const u = DURATION_UNITS.find((d) => d.suffix === unit);
  return u ? Math.round(n * u.ns) : null;
}

/** Renders nanoseconds in the largest whole human unit ("2 hours"). */
export function formatDurationNs(ns: number): string {
  if (ns <= 0) return "0";
  for (const u of DURATION_UNITS) {
    if (ns >= u.ns) {
      const v = ns / u.ns;
      const shown = Number.isInteger(v) ? String(v) : v.toFixed(2);
      return `${shown} ${v === 1 ? u.label.slice(0, -1) : u.label}`;
    }
  }
  return `${ns} ns`;
}

/** The hint under a duration field: "2 hours (7200000000000 ns)". */
export function durationHint(raw: string): string {
  const ns = parseDurationNs(raw);
  return ns === null ? "" : `${formatDurationNs(ns)} (${ns} ns)`;
}

export function errMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

const INT64_MAX = BigInt("9223372036854775807");

/**
 * Parses batch lines of the form `timestamp,value[,k=v;k=v]`. Returns the
 * points or an error message naming the first bad line.
 */
export function parseBatch(metric: string, raw: string): TSDataPoint[] | string {
  const points: TSDataPoint[] = [];
  const lines = raw.split("\n");
  for (let i = 0; i < lines.length; i++) {
    const line = (lines[i] ?? "").trim();
    if (line === "") continue;
    const parts = line.split(",");
    if (parts.length < 2 || parts.length > 3) {
      return `Line ${i + 1}: expected timestamp,value[,k=v;k=v].`;
    }
    const tsRaw = (parts[0] ?? "").trim();
    if (!/^\d+$/.test(tsRaw)) return `Line ${i + 1}: timestamp must be Unix nanoseconds.`;
    // The binding sends a JavaScript number as JSON, exact only to 2^53:
    // adjacent nanoseconds can round to one value and overwrite each other
    // in storage, and a value exact in binary (1700000000000000256) can
    // still serialize to another decimal (1700000000000000300). Compare
    // the decimal the wire carries with the input and reject any change.
    const exactNs = BigInt(tsRaw);
    if (exactNs > INT64_MAX) return `Line ${i + 1}: timestamp is out of range.`;
    const timestampNs = Number(tsRaw);
    const wireNs = JSON.stringify(timestampNs);
    if (wireNs !== exactNs.toString()) {
      return `Line ${i + 1}: timestamp ${exactNs} cannot be represented exactly (nearest is ${wireNs}).`;
    }
    // The whole field must be a finite number: parseFloat would take the
    // prefix of "12oops", and "1e309" overflows to Infinity, which JSON
    // sends as null (stored as 0).
    const valueRaw = (parts[1] ?? "").trim();
    const value = valueRaw === "" ? NaN : Number(valueRaw);
    if (!Number.isFinite(value)) return `Line ${i + 1}: value must be a valid number.`;
    const tags = parts.length === 3 ? parseTags((parts[2] ?? "").replaceAll(";", ",")) : [];
    points.push({ metric, value, timestampNs, ...(tags.length > 0 ? { tags } : {}) });
  }
  if (points.length === 0) return "Enter at least one line.";
  return points;
}
