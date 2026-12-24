/**
 * Wails contract of EmbeddingClient (row 1884).
 *
 * WailsClient.embedding calls the Go EmbeddingBinding (cmd/qrdb/
 * bindings_embedding.go): Embed and BatchEmbed take the snake_case transport
 * request, ListModels takes the provider name ('' for the server default).
 * No method takes a database, since the service is node-wide.
 */

import { describe, it, expect, vi, beforeEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function stubBinding(binding: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { EmbeddingBinding: binding } } });
}

describe('EmbeddingClient — Wails contract', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });

    it('embed sends the snake_case request and returns camelCase usage', async () => {
        const embed = vi.fn<BindingFn>().mockResolvedValue({
            embeddings: [
                [0.25, -0.5],
                [1, 0],
            ],
            model: 'small',
            cached: true,
            usage: { prompt_tokens: 3, total_tokens: 3 },
        });
        stubBinding({ Embed: embed });
        const res = await new WailsClient().embedding.embed({ texts: ['a', 'b'], model: 'small', provider: 'p' });
        expect(embed).toHaveBeenCalledWith({ texts: ['a', 'b'], model: 'small', provider: 'p' });
        expect(res).toEqual({
            embeddings: [
                [0.25, -0.5],
                [1, 0],
            ],
            model: 'small',
            cached: true,
            usage: { promptTokens: 3, totalTokens: 3 },
        });
    });

    it('batchEmbed sends batch_size', async () => {
        const batch = vi.fn<BindingFn>().mockResolvedValue({ embeddings: [[1], [2]], model: 'm' });
        stubBinding({ BatchEmbed: batch });
        const res = await new WailsClient().embedding.batchEmbed({ texts: ['a', 'b'], batchSize: 1 });
        expect(batch).toHaveBeenCalledWith({ texts: ['a', 'b'], batch_size: 1 });
        expect(res.embeddings).toEqual([[1], [2]]);
    });

    it('listModels passes the provider, or empty for the default', async () => {
        const list = vi.fn<BindingFn>().mockResolvedValue({
            models: [{ name: 'small', dimensions: 3, max_tokens: 512 }],
        });
        stubBinding({ ListModels: list });
        const client = new WailsClient();
        const res = await client.embedding.listModels();
        expect(list).toHaveBeenLastCalledWith('');
        expect(res.models).toEqual([{ name: 'small', dimensions: 3, maxTokens: 512 }]);
        await client.embedding.listModels('openai');
        expect(list).toHaveBeenLastCalledWith('openai');
    });

    it('a binding refusal rejects with its message', async () => {
        stubBinding({ Embed: vi.fn<BindingFn>().mockRejectedValue('embedding: texts must not be empty') });
        await expect(new WailsClient().embedding.embed({ texts: [] })).rejects.toThrow(
            'embedding: texts must not be empty',
        );
    });
});
