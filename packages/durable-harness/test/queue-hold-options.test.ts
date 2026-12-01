import { mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { MessageId, type World } from '@workflow/world';
import { createWorld, type LocalWorld } from '@workflow/world-local';
import { vercelAnchors } from 'harness-world';
import { afterEach, describe, expect, it, vi } from 'vitest';
import type { Agent, AgentOptions } from '../src/agent.ts';
import { claudeCode } from '../src/claude-code.ts';
import { codex } from '../src/codex.ts';
import { opencode } from '../src/opencode.ts';
import { pi } from '../src/pi.ts';

const worlds: LocalWorld[] = [];
afterEach(async () => {
  vi.unstubAllEnvs();
  for (const world of worlds.splice(0)) await world.close?.();
});

const factories: Array<[string, (options: AgentOptions) => Agent]> = [
  ['pi', (options) => pi({ ...options, model: 'anthropic/claude-haiku-4.5' })],
  ['claudeCode', (options) => claudeCode({ ...options, model: 'anthropic/claude-haiku-4.5' })],
  ['codex', (options) => codex({ ...options, model: 'openai/gpt-5.4-mini' })],
  ['opencode', (options) => opencode({ ...options, model: 'anthropic/claude-haiku-4.5' })],
];

describe('queueHoldConsumerGroup on the agent factories', () => {
  it.each(factories)('%s claims the wake for its explicit group instead of the environment default', async (_name, factory) => {
    vi.stubEnv('HARNESS_QUEUE_HOLD', '1');
    vi.stubEnv('DURABLE_HARNESS_QUEUE_HOLD_GROUP', 'environment_group');
    const base = createWorld({ dataDir: await mkdtemp(join(tmpdir(), 'dh-hold-options-')), recoverActiveRuns: false });
    worlds.push(base);
    const holds: unknown[] = [];
    const queue: World['queue'] = async (_name, _payload, options) => {
      holds.push(options?.experimental_hold);
      // Inspect the claim without starting a model or a CLI in this test.
      return { messageId: MessageId.parse('msg_hold_options'), experimental_hold: { status: 'not_held', reason: 'lost' } };
    };
    const world = new Proxy<World>(base, {
      get(target, key) {
        if (key === 'queue') return queue;
        if (key === 'capabilities') return { ...target.capabilities, experimental_queueHold: true };
        const value = Reflect.get(target, key);
        return typeof value === 'function' ? value.bind(target) : value;
      },
    });
    const agent = factory({ world, queueHoldConsumerGroup: 'explicit_group', durability: 'strict', anchors: vercelAnchors(), marks: false });
    const { sessionId } = await agent.sessions.start();
    await agent.sessions.send(sessionId, 'hello', 'prompt', { wake: 'backstop' });
    expect(holds).toEqual([{ consumerGroup: 'explicit_group' }]);
  });
});
