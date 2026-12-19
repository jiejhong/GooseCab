import assert from 'node:assert/strict';
import test from 'node:test';
import {
  attestClaudeQuery, claudeCLIVersion, claudeReplyOptions,
  claudeWakeInput, readClaudeWakeTurn,
} from '../scripts/wake-claude-reply.mjs';

const bind = {
  session: 'ac96cefb-7178-40cd-8f83-84f16775e621',
  id: '03e5cc4b-a227-441f-9aee-8130e5385a1c',
  workspace: '/isolated',
  model: 'claude-opus-5-5',
};
const envelope = { session_id: bind.session };
const inputID = { user_message_uuid: bind.id, user_message_uuids: [bind.id] };
const message = { role: 'assistant', id: 'msg_fixture', model: bind.model };
const phases = [
  { ...envelope, type: 'system', subtype: 'init', ...inputID, cwd: bind.workspace,
    claude_code_version: claudeCLIVersion, model: bind.model, permissionMode: 'dontAsk',
    tools: [], mcp_servers: [], plugins: [], skills: [], slash_commands: [] },
  { ...envelope, type: 'stream_event', ...inputID, parent_tool_use_id: null,
    event: { type: 'message_start', message: { ...message, content: [] } } },
  { ...envelope, type: 'assistant', ...inputID, parent_tool_use_id: null,
    message: { ...message, content: [{ type: 'text', text: 'fixture reply' }] } },
  { ...envelope, type: 'result', ...inputID, subtype: 'success', is_error: false,
    num_turns: 1, stop_reason: 'end_turn', permission_denials: [], result: 'fixture reply' },
];
const mock = {
  async initializationResult() {
    return { claude_code_version: claudeCLIVersion, sandbox_enabled: true,
      current_permission_mode: 'dontAsk',
      work_in_flight: { busy: false, background_tasks: 0, session_crons: 0 } };
  },
  async reloadPlugins() { return { commands: [], plugins: [], mcpServers: [], error_count: 0 }; },
  async mcpServerStatus() { return []; },
  async getContextUsage(mode) {
    assert.deepEqual(mode, { detail: 'summary' });
    return { model: bind.model, categories: [{ id: 'free_space', tokens: 500 }],
      agents: [], memoryFiles: [], mcpTools: [], mcpInstructions: [] };
  },
};

test('Claude controls must affirm tool isolation before accepting input', async () => {
  assert.deepEqual(await attestClaudeQuery(mock, bind.model), { cli: claudeCLIVersion, model: bind.model });
  const options = claudeReplyOptions({ ...bind, controller: new AbortController() });
  assert.deepEqual(options.disallowedTools, ['*']);
  assert.equal(options.settings.disableAllHooks, true);
  assert.equal((await options.canUseTool()).behavior, 'deny');
  assert.equal(claudeWakeInput(bind.session, bind.id, '/mcp').message.content[0].text, 'GooseCab message:\n/mcp');
  await assert.rejects(attestClaudeQuery({ ...mock, async mcpServerStatus() { return [{ name: 'drift' }]; } }, bind.model));
  await assert.rejects(attestClaudeQuery({ ...mock, async reloadPlugins() { return {}; } }, bind.model));
  await assert.rejects(attestClaudeQuery(mock, 'claude-other'));
  await assert.rejects(attestClaudeQuery({
    ...mock, async getContextUsage() {
      const value = await mock.getContextUsage({ detail: 'summary' });
      return { ...value, categories: value.categories.concat({ id: 'system_tools', tokens: 1 }) };
    },
  }, bind.model));
});

test('Claude start comes only from a bound model frame; terminal must match it', async () => {
  const starts = [];
  assert.deepEqual(await readClaudeWakeTurn(phases, bind, (turn) => starts.push(turn)),
    { turn: 'msg_fixture', reply: 'fixture reply' });
  assert.deepEqual(starts, ['msg_fixture']);
  for (const [index, drift] of [
    [0, { mcp_servers: [{ name: 'inherited' }] }], [0, { plugins: undefined }],
    [1, { session_id: 'wrong' }], [1, { user_message_uuids: [bind.id, 'another'] }],
    [1, { resume_reason: 'interrupted_turn' }], [2, { parent_tool_use_id: 'tool123' }],
    [2, { message: { ...message, content: [{ type: 'tool_use' }] } }],
    [3, { user_message_uuid: undefined }], [3, { result: 'wrong' }],
    [3, { queued_turn_count: 1 }],
  ]) {
    const invalid = phases.map((phase, i) => i === index ? { ...phase, ...drift } : phase);
    await assert.rejects(readClaudeWakeTurn(invalid, bind, () => {}));
  }
  await assert.rejects(readClaudeWakeTurn(phases.slice(0, -1), bind, () => {}), /terminal result/);
  await assert.rejects(readClaudeWakeTurn(phases, bind, () => { throw new Error('journal write failed'); }),
    /journal write failed/);
});
