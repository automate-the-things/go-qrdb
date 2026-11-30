// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/** Form helpers shared by the Cluster page sections. */

/** The message of an error, without a trailing full stop. */
export function errorText(err: unknown): string {
  const msg = err instanceof Error ? err.message : String(err);
  return msg.replace(/\.+$/, "");
}

/** A shard or replica id typed into a field: an integer of 1 or more, else null. */
export function parseId(raw: string | number | null | undefined): number | null {
  const text = String(raw ?? "").trim();
  if (!/^\d+$/.test(text)) return null;
  const n = Number(text);
  return Number.isSafeInteger(n) && n >= 1 ? n : null;
}
