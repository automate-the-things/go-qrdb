/**
 * WailsClient.rag contract: every RAGBinding call passes the active database
 * first and the Go SDK's snake_case transport request second
 * (sdk/go/transport/rag_types.go), as VectorBinding does.
 */
import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { WailsClient } from '../src/wails.js';

type BindingFn = (...args: unknown[]) => Promise<unknown>;

function installRAGBinding(fns: Record<string, BindingFn>): void {
    vi.stubGlobal('window', { go: { main: { RAGBinding: fns } } });
}

describe('WailsClient rag wire shapes', () => {
    beforeEach(() => {
        vi.unstubAllGlobals();
    });
    afterEach(() => {
        vi.unstubAllGlobals();
    });

    it('ingestDocument sends the snake_case request and maps the answer', async () => {
        const spy = vi.fn<BindingFn>(async () => ({ document_id: 'd1', chunk_count: 2, namespace: 'kb' }));
        installRAGBinding({ IngestDocument: spy });

        const resp = await new WailsClient().rag!.ingestDocument({
            documentId: 'd1', text: 't', namespace: 'kb', metadata: { srcFile: 'a' }, chunkSize: 64,
        });

        expect(spy.mock.calls[0]![0]).toBe('');
        expect(spy.mock.calls[0]![1]).toEqual({
            document_id: 'd1', text: 't', namespace: 'kb', metadata: { srcFile: 'a' }, chunk_size: 64,
        });
        expect(resp).toEqual({ documentId: 'd1', chunkCount: 2, namespace: 'kb' });
    });

    it('query sends top_k and filter and keeps the result order', async () => {
        const spy = vi.fn<BindingFn>(async () => ({
            results: [
                { chunk_text: 'b', score: 0.1, document_id: 'd2', chunk_index: 3 },
                { chunk_text: 'a', score: 0.8, document_id: 'd1', chunk_index: 0 },
            ],
        }));
        installRAGBinding({ Query: spy });

        const resp = await new WailsClient().rag!.query({
            query: 'q', namespace: 'kb', topK: 5, filter: { docType: 'faq' },
        });

        expect(spy.mock.calls[0]![1]).toEqual({ query: 'q', namespace: 'kb', top_k: 5, filter: { docType: 'faq' } });
        expect(resp.results.map((r) => r.documentId)).toEqual(['d2', 'd1']);
        expect(resp.results[0]!.chunkIndex).toBe(3);
    });

    it('query answers an empty list for null results', async () => {
        installRAGBinding({ Query: vi.fn<BindingFn>(async () => ({ results: null })) });

        expect((await new WailsClient().rag!.query({ query: 'q', namespace: 'kb' })).results).toEqual([]);
    });

    it('listDocuments sends namespace, limit and offset and maps the page', async () => {
        const spy = vi.fn<BindingFn>(async () => ({
            documents: [{ id: 'd1', namespace: 'kb', chunk_count: 4 }], total: 9,
        }));
        installRAGBinding({ ListDocuments: spy });

        const resp = await new WailsClient().rag!.listDocuments({ namespace: 'kb', limit: 5, offset: 5 });

        expect(spy.mock.calls[0]![1]).toEqual({ namespace: 'kb', limit: 5, offset: 5 });
        expect(resp).toEqual({ documents: [{ id: 'd1', namespace: 'kb', chunkCount: 4 }], total: 9 });
    });

    it('listDocuments answers an empty page for null documents', async () => {
        installRAGBinding({ ListDocuments: vi.fn<BindingFn>(async () => ({ documents: null, total: 0 })) });

        expect(await new WailsClient().rag!.listDocuments({ namespace: 'kb' })).toEqual({ documents: [], total: 0 });
    });

    it('deleteDocument sends document_id and namespace and maps chunks_removed', async () => {
        const spy = vi.fn<BindingFn>(async () => ({ document_id: 'd1', chunks_removed: 4 }));
        installRAGBinding({ DeleteDocument: spy });

        const resp = await new WailsClient().rag!.deleteDocument({ documentId: 'd1', namespace: 'kb' });

        expect(spy.mock.calls[0]![1]).toEqual({ document_id: 'd1', namespace: 'kb' });
        expect(resp).toEqual({ documentId: 'd1', chunksRemoved: 4 });
    });

    it("databaseScoped('x') passes 'x' first to every RAGBinding call", async () => {
        const calls: Array<{ method: string; args: unknown[] }> = [];
        const record = (method: string, answer: unknown): BindingFn =>
            async (...args: unknown[]) => {
                calls.push({ method, args });
                return answer;
            };
        installRAGBinding({
            IngestDocument: record('IngestDocument', { document_id: 'd', chunk_count: 1, namespace: 'kb' }),
            Query: record('Query', { results: [] }),
            ListDocuments: record('ListDocuments', { documents: [], total: 0 }),
            DeleteDocument: record('DeleteDocument', { document_id: 'd', chunks_removed: 1 }),
        });

        const rag = new WailsClient().databaseScoped('x').rag!;
        await rag.ingestDocument({ documentId: 'd', text: 't', namespace: 'kb' });
        await rag.query({ query: 'q', namespace: 'kb' });
        await rag.listDocuments({ namespace: 'kb' });
        await rag.deleteDocument({ documentId: 'd', namespace: 'kb' });

        expect(calls.map((c) => c.method)).toEqual(['IngestDocument', 'Query', 'ListDocuments', 'DeleteDocument']);
        for (const c of calls) {
            expect(c.args[0]).toBe('x');
            expect(c.args[1]).toMatchObject({ namespace: 'kb' });
        }
    });
});
