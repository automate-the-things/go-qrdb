/**
 * Copyright 2026 Jeremy Hahn
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 *
 * A loopback stand-in for an OpenAI-compatible embedding provider. It answers
 * POST /v1/embeddings ({ input: string[], model }) with one deterministic
 * vector per input, so the real-backend RAG tier runs with no network and no
 * model download. The stub replaces the external provider only: the daemon,
 * its RAG service and the REST handlers are the production ones.
 */

import { createServer, type IncomingMessage, type Server, type ServerResponse } from "http";
import type { AddressInfo } from "net";

/** Length of every vector the stub returns. */
export const STUB_EMBEDDING_DIMENSIONS = 64;

/**
 * stubEmbedding folds the UTF-8 bytes of text into STUB_EMBEDDING_DIMENSIONS
 * buckets and L2-normalises the counts. Equal texts get equal vectors and
 * texts sharing many bytes get close ones, which is all the tier's ranking
 * assertions need. A constant first component keeps the empty text's vector
 * non-zero.
 */
export function stubEmbedding(text: string): number[] {
  const v = new Array<number>(STUB_EMBEDDING_DIMENSIONS).fill(0);
  v[0] = 1;
  for (const b of new TextEncoder().encode(text)) {
    v[b % STUB_EMBEDDING_DIMENSIONS] = (v[b % STUB_EMBEDDING_DIMENSIONS] ?? 0) + 1;
  }
  const norm = Math.sqrt(v.reduce((s, x) => s + x * x, 0));
  return v.map((x) => x / norm);
}

export interface EmbeddingStub {
  /** Base URL to configure as the provider's base_url (ends in /v1). */
  readonly baseUrl: string;
  /** Number of POST /v1/embeddings requests answered so far. */
  requests(): number;
  close(): Promise<void>;
}

function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks).toString("utf8")));
    req.on("error", reject);
  });
}

function send(res: ServerResponse, status: number, body: unknown): void {
  res.writeHead(status, { "Content-Type": "application/json" });
  res.end(JSON.stringify(body));
}

/** startEmbeddingStub listens on an ephemeral 127.0.0.1 port. */
export async function startEmbeddingStub(): Promise<EmbeddingStub> {
  let count = 0;
  const server: Server = createServer((req, res) => {
    void (async () => {
      if (req.method !== "POST" || req.url !== "/v1/embeddings") {
        send(res, 404, { error: { message: `no route ${req.method} ${req.url}` } });
        return;
      }
      let parsed: { input?: unknown; model?: unknown };
      try {
        parsed = JSON.parse(await readBody(req)) as { input?: unknown; model?: unknown };
      } catch {
        send(res, 400, { error: { message: "body is not JSON" } });
        return;
      }
      const inputs = typeof parsed.input === "string" ? [parsed.input] : parsed.input;
      if (!Array.isArray(inputs) || !inputs.every((s) => typeof s === "string")) {
        send(res, 400, { error: { message: "input must be a string or an array of strings" } });
        return;
      }
      count++;
      send(res, 200, {
        object: "list",
        data: inputs.map((s: string, index: number) => ({ object: "embedding", embedding: stubEmbedding(s), index })),
        model: typeof parsed.model === "string" ? parsed.model : "stub",
        usage: { prompt_tokens: 0, total_tokens: 0 },
      });
    })();
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve());
  });
  const { port } = server.address() as AddressInfo;
  return {
    baseUrl: `http://127.0.0.1:${port}/v1`,
    requests: () => count,
    close: () => new Promise<void>((resolve) => server.close(() => resolve())),
  };
}
