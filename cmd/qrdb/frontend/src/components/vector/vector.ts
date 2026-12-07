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

// The vector page's shared pieces: the sheet names, the enum labels and the
// parsers its forms use.

import type { Client, VectorData } from "@qrdb/sdk";

export type VectorClient = NonNullable<Client["vector"]>;

/** ?sheet= names. A vector sheet is vec-v-<namespace>/<id>. */
export const CREATE_NS_SHEET = "vec-ns-create";
export const UPSERT_SHEET = "vec-upsert";
export const BATCH_SHEET = "vec-batch";
export const VECTOR_SHEET = "vec-v-";

export function vectorSheet(namespace: string, id: string): string {
  return `${VECTOR_SHEET}${namespace}/${id}`;
}

/** The namespace and id a vector sheet names, or null. Namespaces hold no "/". */
export function parseVectorSheet(sheet: string): { namespace: string; id: string } | null {
  if (!sheet.startsWith(VECTOR_SHEET)) return null;
  const rest = sheet.slice(VECTOR_SHEET.length);
  const at = rest.indexOf("/");
  if (at <= 0 || at === rest.length - 1) return null;
  return { namespace: rest.slice(0, at), id: rest.slice(at + 1) };
}

/** The SDK maps the wire's metric and index names to enum numbers. */
export const METRIC_LABELS: Record<number, string> = { 0: "Cosine", 1: "Euclidean", 2: "Dot product" };
export const INDEX_LABELS: Record<number, string> = { 0: "HNSW", 1: "Flat", 2: "IVF" };

export const METRIC_OPTIONS = [
  { value: "0", label: "Cosine" },
  { value: "1", label: "Euclidean" },
  { value: "2", label: "Dot product" },
];

export function enumLabel(value: unknown, labels: Record<number, string>): string {
  if (typeof value === "number") return labels[value] ?? String(value);
  if (typeof value === "string" && value !== "") return value;
  return "unknown";
}

export interface NamespaceInfoView {
  dimension: number;
  distanceMetric: string;
  indexType: string;
  vectorCount: number;
}

/** A namespace info response in either field spelling. */
export function namespaceInfoView(raw: unknown): NamespaceInfoView {
  const n = (raw ?? {}) as Record<string, unknown>;
  return {
    dimension: (n.dimension as number) ?? (n.dimensions as number) ?? 0,
    distanceMetric: enumLabel(n.distanceMetric ?? n.distance_metric, METRIC_LABELS),
    indexType: enumLabel(n.indexType ?? n.index_type, INDEX_LABELS),
    vectorCount: (n.vectorCount as number) ?? (n.vector_count as number) ?? 0,
  };
}

export interface IndexStatsView {
  totalVectors: number;
  dimensions: number;
  indexType: string;
  distanceMetric: string;
  lastRebuilt: string;
}

/** An index stats response in either field spelling. */
export function indexStatsView(raw: unknown): IndexStatsView {
  const s = (raw ?? {}) as Record<string, unknown>;
  return {
    totalVectors: (s.totalVectors as number) ?? (s.total_vectors as number) ?? 0,
    dimensions: (s.dimensions as number) ?? (s.dimension as number) ?? 0,
    indexType: enumLabel(s.indexType ?? s.index_type, INDEX_LABELS),
    distanceMetric: enumLabel(s.distanceMetric ?? s.distance_metric, METRIC_LABELS),
    lastRebuilt: (s.lastRebuilt as string) ?? (s.last_rebuilt as string) ?? "N/A",
  };
}

export function errMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

/** Comma-separated numbers; entries that are not finite numbers are dropped. */
export function parseVectorValues(raw: string): number[] {
  return raw
    .split(",")
    .map((v) => parseFloat(v.trim()))
    .filter((v) => Number.isFinite(v));
}

/**
 * Comma-separated numbers, strictly: the error names the first entry that
 * is not a number. Empty input is no vector and no error.
 */
export function parseVectorStrict(raw: string): { value: number[] | null; error: string } {
  const parts = raw
    .split(",")
    .map((v) => v.trim())
    .filter((v) => v.length > 0);
  if (parts.length === 0) return { value: null, error: "" };
  const out: number[] = [];
  for (const p of parts) {
    const n = Number(p);
    if (!Number.isFinite(n)) return { value: null, error: `Invalid number: ${p}` };
    out.push(n);
  }
  return { value: out, error: "" };
}

/** A JSON object, or an error message naming what. Empty input is an error. */
export function parseJsonObject(raw: string, what: string): Record<string, unknown> | string {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      return parsed as Record<string, unknown>;
    }
  } catch {
    // fall through
  }
  return `${what} must be a JSON object.`;
}

/**
 * The list route sends uint64 ids as JSON numbers, which JavaScript has
 * already rounded past 2^53 (9007199254740993 arrives as
 * 9007199254740992). Such an id may name a different vector, so it never
 * reaches getVector or updateMetadata. Returns the id as shown, or null
 * when it is exact.
 */
export function unsafeNumericId(id: unknown): string | null {
  if (typeof id === "number") {
    return Number.isSafeInteger(id) || !Number.isInteger(id) ? null : String(id);
  }
  if (typeof id === "string" && /^\d+$/.test(id) && BigInt(id) > BigInt(Number.MAX_SAFE_INTEGER)) {
    return id;
  }
  return null;
}

/** A batch of {id, vector, metadata?} objects, or the first problem found. */
export function parseBatchVectors(raw: string): VectorData[] | string {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return "Batch must be a JSON array of {id, vector, metadata?} objects.";
  }
  if (!Array.isArray(parsed) || parsed.length === 0) {
    return "Batch must be a non-empty JSON array of {id, vector, metadata?} objects.";
  }
  const out: VectorData[] = [];
  for (const [i, item] of parsed.entries()) {
    const o = item as Record<string, unknown> | null;
    const vec = o?.vector;
    if (
      o === null ||
      typeof o !== "object" ||
      typeof o.id !== "string" ||
      o.id === "" ||
      !Array.isArray(vec) ||
      vec.length === 0 ||
      !vec.every((n) => typeof n === "number" && Number.isFinite(n))
    ) {
      return `Batch item ${i + 1} needs a string id and a vector of finite numbers.`;
    }
    // The transports send all-digit ids as JSON numbers; past 2^53 - 1
    // Number() rounds them onto a different id, so refuse those here.
    if (/^\d+$/.test(o.id) && BigInt(o.id) > BigInt(Number.MAX_SAFE_INTEGER)) {
      return `Batch item ${i + 1} id ${o.id} exceeds the largest exact numeric id (${Number.MAX_SAFE_INTEGER}).`;
    }
    const md = o.metadata;
    if (md !== undefined && (typeof md !== "object" || md === null || Array.isArray(md))) {
      return `Batch item ${i + 1} metadata must be a JSON object.`;
    }
    out.push({
      id: o.id,
      vector: vec as number[],
      ...(md !== undefined ? { metadata: md as Record<string, unknown> } : {}),
      version: 0,
      createdAt: 0,
      updatedAt: 0,
    });
  }
  return out;
}

/** A search or list row: id, score and metadata as the table shows them. */
export interface ResultRow {
  index: number;
  id: string;
  score: number;
  metadata: string;
}

export function resultRows(results: readonly unknown[]): ResultRow[] {
  return results.map((result, i) => {
    const r = result as Record<string, unknown>;
    return {
      index: i + 1,
      id: String(r.id ?? ""),
      score: (r.score as number) ?? (r.distance as number) ?? 0,
      metadata: JSON.stringify(r.metadata ?? {}),
    };
  });
}
