// Copyright 2026 Jeremy Hahn
// SPDX-License-Identifier: Apache-2.0

/** The sheet names Access > Tenants deep-links with `?sheet=`. */
export const CREATE_TENANT_SHEET = "create-tenant";

/** The per-tenant barrier sheets, each named `<kind>-<tenant id>`. */
export const BARRIER_SHEETS = ["barrier-init", "holders", "unseal", "enable-encryption"] as const;
export type BarrierSheet = (typeof BARRIER_SHEETS)[number];

/** Splits a `?sheet=` value into a barrier sheet and its tenant, or null. */
export function parseBarrierSheet(sheet: string): { kind: BarrierSheet; tenantId: string } | null {
  for (const kind of BARRIER_SHEETS) {
    const prefix = `${kind}-`;
    if (sheet.startsWith(prefix) && sheet.length > prefix.length) {
      return { kind, tenantId: sheet.slice(prefix.length) };
    }
  }
  return null;
}

/** Triggers a browser download of a PEM certificate. Never a key. */
export function downloadPem(filename: string, pem: string): void {
  const blob = new Blob([pem], { type: "application/x-pem-file" });
  const url = URL.createObjectURL(blob);
  const a = document.createElement("a");
  a.href = url;
  a.download = filename;
  a.click();
  URL.revokeObjectURL(url);
}
