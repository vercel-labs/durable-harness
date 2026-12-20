import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { BACKGROUND_CONTEXT } from '@earendil-works/chord/context';
import type { ConversationId, Seq, StorageWrite } from '@earendil-works/pi-durable';
import { registerStorageConformance } from '@earendil-works/pi-durable/testing';
import { createWorld, type LocalWorld } from '@workflow/world-local';
import { Yield } from 'harness-world';
import { ulid } from 'ulid';
import type { AcquireMachine, AcquireMachineRequest } from 'harness-world-process';
import { afterAll, describe, expect, it, vi } from 'vitest';
import { worldStorage } from './index.ts';
import { NotRunError, sandboxSessionOf } from './sandbox.ts';
import { WorldStorage } from './storage.ts';

const worlds: LocalWorld[] = [];
afterAll(async () => {
  for (const w of worlds.splice(0)) await w.close?.();
});

let world: LocalWorld | undefined;
async function sharedWorld(): Promise<LocalWorld> {
  if (!world) {
    world = createWorld({ dataDir: await mkdtemp(join(tmpdir(), 'pi-world-')), recoverActiveRuns: false });
    worlds.push(world);
  }
  return world;
}

// Pi's own Storage conformance suite, run against a Workflow World. Each case
// gets a fresh session (run) on one world-local data directory.
registerStorageConformance({ describe, expect, it }, 'worldStorage on world-local', async (use) => {
  const w = await sharedWorld();
  const storage = await worldStorage(w, await worldStorage.create(w));
  try {
    await use(storage);
  } finally {
    await storage.close(BACKGROUND_CONTEXT).catch(() => {});
  }
});

// The same cases again, and afterwards a second process reopens the session
// from the log and must read back exactly what the first one holds.
registerStorageConformance({ describe, expect, it }, 'worldStorage, replayed after every case', async (use) => {
  const w = await sharedWorld();
  const id = await worldStorage.create(w);
  const storage = await worldStorage(w, id);
  await use(storage);
  const before = await dump(storage).catch(() => undefined); // Some cases close the storage themselves.
  await storage.close(BACKGROUND_CONTEXT).catch(() => {});
  const reopened = await worldStorage(w, id);
  try {
    if (before) expect(await dump(reopened)).toEqual(before);
  } finally {
    await reopened.close(BACKGROUND_CONTEXT);
  }
});

async function dump(storage: Awaited<ReturnType<typeof worldStorage>>) {
  const c = BACKGROUND_CONTEXT;
  return {
    conversations: (await storage.scanConversations({}, 10_000, undefined, c)).items,
    tasks: (await storage.scanTasks({}, 10_000, undefined, c)).items,
    submissions: (await storage.scanSubmissions({}, 10_000, undefined, c)).items,
  };
}

describe('batched commits', () => {
  const ctx = BACKGROUND_CONTEXT;

  async function fixture() {
    const world = createWorld({ dataDir: await mkdtemp(join(tmpdir(), 'pi-batches-')), recoverActiveRuns: false });
    worlds.push(world);
    const id = await worldStorage.create(world);
    const storage = await worldStorage(world, id);
    const batch = async (): Promise<StorageWrite[]> => [{ type: 'conversation', value: { id: await storage.mintId<ConversationId>() } }];
    const receipts: [number, Seq][] = [];
    const receive = (index: number, seq: Seq) => receipts.push([index, seq]);
    return { world, id, storage, batch, receipts, receive };
  }

  it('stores each batch at its own sequence and stops at the first refused batch', async () => {
    const { world, id, storage, batch, receipts, receive } = await fixture();
    const first = await batch();
    const second = await batch();
    const third = await batch();
    const result = await storage.commit([first, second, first, third], receive, ctx);
    expect(result).toMatchObject({ kind: 'refused', stored: 2, refused: expect.any(Error) });
    expect(receipts).toEqual([[0, 1], [1, 2]]);
    await storage.close(ctx);

    const reopened = await worldStorage(world, id);
    expect((await reopened.scanConversations({}, 10, undefined, ctx)).items).toHaveLength(2);
    expect(await reopened.commit([third], receive, ctx)).toEqual({ kind: 'stored', stored: 1 });
    expect(receipts.at(-1)).toEqual([0, 3]);
    await reopened.close(ctx);
  });

  it('stops between batches when the process dies after its first write, before any receipt', async () => {
    const { world, id, storage, batch, receipts, receive } = await fixture();
    const create = world.events.create.bind(world.events);
    let landed!: () => void;
    const firstWrite = new Promise<void>((resolve) => (landed = resolve));
    const writes = vi.spyOn(world.events, 'create').mockImplementation(async (...args) => {
      const result = await create(...args);
      storage.abandon();
      landed();
      return result;
    });
    let settled = false;
    const commit = storage.commit([await batch(), await batch()], receive, ctx);
    void commit.finally(() => (settled = true));
    await firstWrite;

    const reopened = await worldStorage(world, id);
    expect((await reopened.scanConversations({}, 10, undefined, ctx)).items).toHaveLength(1);
    expect(writes).toHaveBeenCalledTimes(1);
    expect(receipts).toEqual([]);
    expect(settled).toBe(false);
    await reopened.close(ctx);
  });

  it('reports only confirmed batches after a lost reply and replays the write that landed', async () => {
    const { world, id, storage, batch, receipts, receive } = await fixture();
    const create = world.events.create.bind(world.events);
    const lost = new Error('lost reply');
    let writes = 0;
    vi.spyOn(world.events, 'create').mockImplementation(async (...args) => {
      const result = await create(...args);
      if (++writes === 2) throw lost;
      return result;
    });
    await expect(storage.commit([await batch(), await batch(), await batch()], receive, ctx)).rejects.toBe(lost);
    storage.abandon();
    expect(receipts).toEqual([[0, 1]]);

    const reopened = await worldStorage(world, id);
    expect((await reopened.scanConversations({}, 10, undefined, ctx)).items).toHaveLength(2);
    await reopened.close(ctx);
  });
});

describe("the session's recorded config", () => {
  it('is recorded on run_created with the trace audience, and every storage of the session reads it back, frozen', async () => {
    const w = await sharedWorld();
    const id = await WorldStorage.create(w, { traceAudience: 'public', config: { route: 'public', allowPublicSandbox: true } });
    const storage = await worldStorage(w, id);
    const reopened = await worldStorage(w, id, { traceAudience: 'private' });
    try {
      for (const s of [storage, reopened]) {
        expect(s.config).toEqual({ route: 'public', allowPublicSandbox: true, traceAudience: 'public' });
        expect(Object.isFrozen(s.config)).toBe(true);
        expect(() => {
          (s.config as Record<string, unknown>).route = 'private';
        }).toThrow(TypeError);
      }
    } finally {
      await storage.close(BACKGROUND_CONTEXT).catch(() => {});
      await reopened.close(BACKGROUND_CONTEXT).catch(() => {});
    }
  });

  it('an open that creates the session records it too; a session that recorded none has none', async () => {
    const w = await sharedWorld();
    const created = await worldStorage(w, `wrun_${ulid()}`, { config: { route: 'public' } });
    const plain = await worldStorage(w, await worldStorage.create(w));
    try {
      expect(created.config).toEqual({ route: 'public' });
      expect((await worldStorage(w, created.sessionId)).config).toEqual({ route: 'public' });
      // An existing session keeps what it recorded: config given to a later open is not written.
      expect((await worldStorage(w, plain.sessionId, { config: { route: 'public' } })).config).toBeUndefined();
      expect(plain.config).toBeUndefined();
    } finally {
      await created.close(BACKGROUND_CONTEXT).catch(() => {});
      await plain.close(BACKGROUND_CONTEXT).catch(() => {});
    }
  });

  it("the sandbox attach hands the factory the session's recorded config, with every acquire", async () => {
    const w = await sharedWorld();
    const storage = await worldStorage(w, await WorldStorage.create(w, { config: { route: 'public' } }));
    const requests: AcquireMachineRequest[] = [];
    const acquire: AcquireMachine = async (request) => {
      requests.push(request);
      throw new Yield('contended', 1);
    };
    try {
      await expect(sandboxSessionOf(storage, acquire).attach()).rejects.toBeInstanceOf(NotRunError);
      expect(requests).toHaveLength(1);
      expect(requests[0]!.config).toBe(storage.config);
      expect(requests[0]!.config).toEqual({ route: 'public' });
    } finally {
      await storage.close(BACKGROUND_CONTEXT).catch(() => {});
    }
  });
});
