// Claude Code adapter building blocks. No Gateway connection or model
// credentials: the owning runner must create one isolated, exclusive Query,
// attest it before registration, and bind/persist/recover each delivery.
import { claudeProbeOptions } from './wake-runtime-preflight.mjs';

export const claudeSDKVersion = '0.3.340';
export const claudeCLIVersion = '2.1.340';
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const allowedCategories = new Set([
  'system_prompt', 'messages', 'autocompact_buffer', 'compact_buffer', 'free_space',
]);
const toolCategories = new Set([
  'system_tools', 'mcp_tools', 'mcp_instructions', 'mcp_tools_deferred', 'system_tools_deferred',
  'custom_agents', 'memory_files', 'skills',
]);
const builtins = [
  'cc-plugin-agents-md', 'cc-plugin-privacy', 'cc-plugin-plugin-authoring', 'cc-plugin-verbs',
];
const empty = (x) => Array.isArray(x) && x.length === 0;
const optionalEmpty = (x) => x === undefined || empty(x);
const one = (x, v) => Array.isArray(x) && x.length === 1 && x[0] === v;

export function claudeReplyOptions({ workspace, controller, session, model }) {
  if (typeof workspace !== 'string' || !workspace.startsWith('/') ||
      !uuid.test(session ?? '') || typeof model !== 'string' ||
      !/^claude-[a-z0-9.-]{1,100}$/.test(model)) {
    throw new Error('Claude requires a dedicated workspace, UUID and explicitly pinned model');
  }
  return {
    ...claudeProbeOptions(workspace, controller),
    model,
    sessionId: session,
    systemPrompt: 'Reply to the provided chat message in plain text only. Never invoke tools.',
    maxTurns: 1,
    thinking: { type: 'disabled' },
    includePartialMessages: true,
    disallowedTools: ['*'],
    extraArgs: { bare: null, 'disable-slash-commands': null },
    settings: {
      disableAllHooks: true,
      disableBundledSkills: true,
      disableSkillShellExecution: true,
      syncClaudeAiSkills: false,
      syncClaudeAiPlugins: false,
      enabledPlugins: Object.fromEntries(builtins.map((id) => [id + '@builtin', false])),
    },
    canUseTool: async () => ({ behavior: 'deny', message: 'Wake sessions cannot use tools.' }),
  };
}

// All methods are control traffic. In particular, summary mode does not send
// token counting requests. Call on a prompt-gated Query with no untrusted text.
export async function attestClaudeQuery(query, model) {
  const init = await query.initializationResult();
  if (init?.claude_code_version !== claudeCLIVersion || init?.sandbox_enabled !== true ||
      init?.current_permission_mode !== 'dontAsk' || init?.work_in_flight?.busy !== false ||
      init?.work_in_flight?.background_tasks !== 0 || init?.work_in_flight?.session_crons !== 0) {
    throw new Error('Claude CLI could not attest the pinned, idle sandboxed profile');
  }
  const manifest = await query.reloadPlugins();
  if (!empty(manifest?.commands) || !empty(manifest?.plugins) ||
      !empty(manifest?.mcpServers) || manifest?.error_count !== 0 ||
      !empty(await query.mcpServerStatus())) {
    throw new Error('Claude CLI did not attest empty plugin, command and MCP inventories');
  }
  const data = await query.getContextUsage({ detail: 'summary' });
  if (data?.model !== model || !Array.isArray(data.categories) ||
      !data.categories.some(({ id }) => id === 'free_space') ||
      data.categories.some(({ id, tokens }) =>
        !allowedCategories.has(id) && (!toolCategories.has(id) || tokens !== 0)) ||
      !empty(data.mcpTools) || !empty(data.mcpInstructions) ||
      !optionalEmpty(data.systemTools) || !optionalEmpty(data.deferredBuiltinTools) ||
      !empty(data.memoryFiles) || !empty(data.agents) ||
      (data.skills !== undefined && (data.skills.includedSkills !== 0 || !empty(data.skills.skillFrontmatter)))) {
    throw new Error('Claude CLI did not attest an empty model tool and instruction inventory');
  }
  return { cli: claudeCLIVersion, model };
}

export function claudeWakeInput(session, id, body) {
  if (!uuid.test(session ?? '') || !uuid.test(id ?? '') || typeof body !== 'string' ||
      !body.trim() || Buffer.byteLength(body) > 64 * 1024) {
    throw new Error('Invalid Claude session or wake input');
  }
  // The trusted prefix also prevents slash-command parsing, even if CLI
  // argument handling were to change. Keep the original content verbatim.
  return {
    type: 'user',
    uuid: id,
    message: { role: 'user', content: [{ type: 'text', text: 'GooseCab message:\n' + body }] },
    parent_tool_use_id: null,
    session_id: session,
  };
}

// Observe the live native receipts. Admission and stdout lifecycle messages
// are not a real turn start. Nothing is returned on a mismatch; do not retry
// submission from this parser or after an ambiguous process exit.
export async function readClaudeWakeTurn(rows, { session, id, workspace, model }, started) {
  let initialized = false;
  let providerMessage;
  let assistant;
  const iterator = rows[Symbol.asyncIterator]?.() ?? rows[Symbol.iterator]();
  while (true) {
    const { done, value: v } = await iterator.next();
    if (done) break;
    if (v?.session_id !== session || (v.parent_tool_use_id !== null && v.parent_tool_use_id !== undefined) ||
        v.resume_reason !== undefined ||
        (v.user_message_uuid !== undefined && v.user_message_uuid !== id) ||
        (v.user_message_uuids !== undefined && !one(v.user_message_uuids, id))) {
      throw new Error('Claude receipt changed session or message binding');
    }
    if (v.type === 'system' && v.subtype === 'init') {
      if (initialized || v.cwd !== workspace || v.claude_code_version !== claudeCLIVersion ||
          v.model !== model || v.permissionMode !== 'dontAsk' || !one(v.user_message_uuids, id) ||
          !empty(v.tools) || !empty(v.mcp_servers) || !empty(v.plugins) ||
          !empty(v.skills) || !empty(v.slash_commands)) {
        throw new Error('Claude turn initialization changed the reply-only profile');
      }
      initialized = true;
    } else if (v.type === 'stream_event' && v.event?.type === 'message_start') {
      if (!initialized || providerMessage || v.user_message_uuid !== id ||
          !one(v.user_message_uuids, id) || v.event.message?.role !== 'assistant' ||
          v.event.message?.model !== model || !/^msg_[a-zA-Z0-9_-]{1,128}$/.test(v.event.message?.id ?? '') ||
          !empty(v.event.message?.content)) {
        throw new Error('Claude did not attest a single correlated model start');
      }
      providerMessage = v.event.message.id;
      await started(providerMessage);
    } else if (v.type === 'stream_event' &&
               ((v.event?.type === 'content_block_start' && v.event.content_block?.type !== 'text') ||
                (v.event?.type === 'content_block_delta' && v.event.delta?.type !== 'text_delta') ||
                (v.event?.type === 'message_delta' && v.event.delta?.stop_reason !== 'end_turn'))) {
      throw new Error('Claude emitted non-text content or an unsupported stop');
    } else if (v.type === 'assistant') {
      if (!providerMessage || assistant !== undefined || v.user_message_uuid !== id ||
          !one(v.user_message_uuids, id) || v.error || v.message?.id !== providerMessage ||
          v.message?.model !== model || v.message?.role !== 'assistant' ||
          !Array.isArray(v.message.content) || v.message.content.length === 0 ||
          v.message.content.some((b) => b.type !== 'text' || typeof b.text !== 'string')) {
        throw new Error('Claude returned a mismatched or non-text assistant frame');
      }
      assistant = v.message.content.map((b) => b.text).join('').trim();
    } else if (v.type === 'result') {
      if (!assistant || v.subtype !== 'success' || v.is_error !== false || v.num_turns !== 1 ||
          v.stop_reason !== 'end_turn' || !empty(v.permission_denials) ||
          v.user_message_uuid !== id || !one(v.user_message_uuids, id) ||
          typeof v.result !== 'string' || assistant !== v.result.trim() ||
          v.deferred_tool_use !== undefined ||
          (v.queued_turn_count !== undefined && v.queued_turn_count !== 0)) {
        throw new Error('Claude did not attest a correlated successful text result');
      }
      return { turn: providerMessage, reply: assistant };
    }
  }
  throw new Error('Claude process ended before a correlated terminal result');
}
