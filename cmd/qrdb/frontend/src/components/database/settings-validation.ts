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

// The checks the database settings sections share: Go durations, addresses,
// whole numbers typed into a text field, and the peers lists.

/** The result of a save, shown under its section. */
export type Outcome = { kind: "success" | "error"; message: string } | null;

/** A Go duration string: one or more number+unit terms, e.g. "1h30m". */
const DURATION_PATTERN = /^(\d+(\.\d+)?(ns|us|µs|ms|s|m|h))+$/;
const DURATION_TERM = /(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)/g;
const UNIT_SECONDS: Record<string, number> = {
  ns: 1e-9,
  us: 1e-6,
  "µs": 1e-6,
  ms: 1e-3,
  s: 1,
  m: 60,
  h: 3600,
};

/** Seconds in a Go duration string, or null when it does not parse. */
export function durationSeconds(text: string): number | null {
  if (!DURATION_PATTERN.test(text)) return null;
  let total = 0;
  for (const m of text.matchAll(DURATION_TERM)) {
    total += Number(m[1]) * (UNIT_SECONDS[m[2] ?? ""] ?? 0);
  }
  return total;
}

/** An http: or https: URL with a non-empty host (the REST transport's address). */
export function isHttpUrl(text: string): boolean {
  let url: URL;
  try {
    url = new URL(text);
  } catch {
    return false;
  }
  return (url.protocol === "http:" || url.protocol === "https:") && url.hostname !== "";
}

/** A host:port (or [ipv6]:port) address with a port in 1..65535. */
export function isHostPort(text: string): boolean {
  const m = /^(\[[0-9a-fA-F:.]+\]|[^\s:[\]]+):(\d{1,5})$/.exec(text);
  if (m === null) return false;
  const port = Number(m[2]);
  return port >= 1 && port <= 65535;
}

/**
 * The text of a number field as a value: a string, or a number when the
 * field is bound as type="number". Both are normalised to trimmed text.
 */
function fieldText(v: string | number | null | undefined): string {
  if (v === null || v === undefined) return "";
  if (typeof v === "number") return Number.isNaN(v) ? "" : String(v);
  return v.trim();
}

/** Whether a field holds nothing. */
export function isBlank(v: string | number | null | undefined): boolean {
  return fieldText(v) === "";
}

/** Whether a field holds a whole number of at least min. */
export function isIntAtLeast(v: string | number | null | undefined, min: number): boolean {
  const text = fieldText(v);
  return /^\d+$/.test(text) && Number(text) >= min;
}

/** A field's whole number; call only after isIntAtLeast. */
export function intOf(v: string | number | null | undefined): number {
  return Number(fieldText(v));
}

/** Splits a peers list on commas, whitespace and newlines. */
export function splitList(text: string): string[] {
  return text
    .split(/[\s,]+/)
    .map((p) => p.trim())
    .filter((p) => p.length > 0);
}

/** An error's message, or fallback for a thrown non-Error. */
export function errorMessage(err: unknown, fallback: string): string {
  return err instanceof Error ? err.message : fallback;
}

/** The classes of a multi-line text field, matching TextInput. */
export const TEXTAREA =
  "w-full min-w-0 rounded-sm border border-outline bg-basalt px-2 py-1 font-mono text-xs text-bone transition-colors duration-(--motion-state) placeholder:text-lichen hover:border-lichen focus-visible:border-verdigris disabled:cursor-not-allowed disabled:opacity-50";
