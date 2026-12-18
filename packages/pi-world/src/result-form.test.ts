import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { BACKGROUND_CONTEXT as ctx } from '@earendil-works/chord/context';
import { type ConversationId, MemoryStorage, type StorageWrite } from '@earendil-works/pi-durable';
import { createWorld } from '@workflow/world-local';
import { afterAll, afterEach, expect, it, vi } from 'vitest';
import { WorldStorage } from './storage.ts';

const world = createWorld({ dataDir: await mkdtemp(join(tmpdir(), 'pi-result-')), recoverActiveRuns: false });
afterAll(() => world.close?.());
afterEach(() => vi.restoreAllMocks());

async function open() {
  const storage = await WorldStorage.open(world, await WorldStorage.create(world));
  const batch = async (): Promise<StorageWrite[]> => [{ type: 'conversation', value: { id: await storage.mintId<ConversationId>() } }];
  return { storage, batch };
}

// The workspace pins pi-durable 1.0.4. Vary only the scratch commit's answer.
// Real writes still use Pi's prepareCommit and go to world-local.
const peer: { commit(...args: Parameters<MemoryStorage['commit']>): Promise<unknown> } = MemoryStorage.prototype;

it.each<[string, () => unknown, boolean]>([
  ['1.5.0 through 1.6.0', () => ({ stored: 1 }), false],
  ['1.6.1 and later', () => ({ kind: 'stored', stored: 1 }), true],
  ['a rejected commit', () => Promise.reject(new Error('unsupported batch')), true],
  ['a refused batch', () => ({ stored: 0, refused: new Error('refused') }), true],
  ['a sequence', () => 1, true],
  ['an unknown result', () => ({ stored: 1, status: 'ok' }), true],
  ['an inherited count', () => Object.create({ stored: 1 }, { ok: { value: true, enumerable: true } }), true],
  ['no result', () => null, true],
])('preserves the result keys and refusal reason for %s', async (_, answer, tagged) => {
  const probe = vi.spyOn(peer, 'commit').mockImplementation(async () => answer());
  const { storage, batch } = await open();
  const prepare = vi.spyOn(MemoryStorage.prototype, 'prepareCommit');
  const receive = vi.fn();
  try {
    const first = await batch();
    const stored = await storage.commit([first, await batch()], receive, ctx);
    expect(stored).toStrictEqual(tagged ? { kind: 'stored', stored: 2 } : { stored: 2 });
    const result = await storage.commit([await batch(), first, await batch()], receive, ctx);
    const refusal = prepare.mock.results.at(-1)!;
    expect(refusal.type).toBe('throw');
    const partial = { stored: 1, refused: refusal.value };
    expect(result).toStrictEqual(tagged ? { kind: 'refused', ...partial } : partial);
    expect('refused' in result && result.refused).toBe(refusal.value);
    expect(receive.mock.calls).toEqual([[0, 1], [1, 2], [0, 3]]);
    expect(probe).toHaveBeenCalledExactlyOnceWith(
      [[{ type: 'conversation', value: { id: expect.anything() } }]], expect.any(Function), ctx,
    );
  } finally {
    await storage.close(ctx);
  }
});

it('skips the result check for a single batch before Pi 1.5', async () => {
  const { storage, batch } = await open();
  const probe = vi.spyOn(peer, 'commit');
  expect(await storage.commit(await batch(), ctx)).toBe(1);
  expect(probe).not.toHaveBeenCalled();
  await storage.close(ctx);
});

it('lets a second session commit and close while the first is still checking its result form', async () => {
  const first = await open();
  const second = await open();
  let start!: () => void;
  const started = new Promise<void>((resolve) => { start = resolve; });
  let release!: () => void;
  const blocked = new Promise<void>((resolve) => { release = resolve; });
  const probe = vi.spyOn(peer, 'commit').mockImplementationOnce(() => {
    start();
    return blocked;
  }).mockResolvedValue({ stored: 1 });
  const pending = first.storage.commit([await first.batch()], vi.fn(), ctx);
  try {
    await started;
    const batches = [await second.batch(), await second.batch()];
    const results = await Promise.all(batches.map((batch) => second.storage.commit([batch], vi.fn(), ctx)));
    expect(results).toStrictEqual([{ stored: 1 }, { stored: 1 }]);
    expect(probe).toHaveBeenCalledTimes(2);
    await second.storage.close(ctx);
  } finally {
    release();
  }
  expect(await pending).toStrictEqual({ kind: 'stored', stored: 1 });
  await first.storage.close(ctx);
});

it('keeps the result check out of the session', async () => {
  // Stand in for a Pi that takes batches: it stores them in the instance it was asked on.
  vi.spyOn(peer, 'commit').mockImplementation(async function (this: MemoryStorage, batches) {
    for (const writes of batches as unknown as StorageWrite[][]) this.prepareCommit(writes).apply();
    return { stored: 1 };
  });
  const { storage } = await open();
  const id = await storage.mintId<ConversationId>();
  const receive = vi.fn();
  expect(await storage.commit([[{ type: 'conversation', value: { id } }]], receive, ctx)).toStrictEqual({ stored: 1 });
  // The session's first commit is still sequence 1, and its next ID follows the one it minted.
  expect(receive.mock.calls).toEqual([[0, 1]]);
  expect(await storage.mintId()).toBe(Number(id) + 1);
  await storage.close(ctx);
  const reopened = await WorldStorage.open(world, storage.sessionId);
  expect((await reopened.scanConversations({}, 10, undefined, ctx)).items.map((c) => c.id)).toEqual([id]);
  await reopened.close(ctx);
});
