// Optional real pinned Claude process smoke. No account, hosted network, or
// Gateway. Run only on a Mac with the isolated SDK installed under PREFIX.
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { isAbsolute, join } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import test from 'node:test';
import {
  attestClaudeQuery, claudeReplyOptions, claudeSDKVersion, claudeWakeInput, readClaudeWakeTurn,
} from '../scripts/wake-claude-reply.mjs';

const prefix = process.env.GOOSECAB_CLAUDE_SDK_PREFIX;
const model = 'claude-opus-5-5';
const sid = 'ac96cefb-7178-40cd-8f83-84f16775e621';
const inputIDs = ['03e5cc4b-a227-441f-9aee-8130e5385a1c', '25bb2e65-e2c1-4f0a-a398-e55fe4a7c474'];

async function runChild() {
  const pkgDir = join(prefix, 'node_modules', '@anthropic-ai', 'claude-agent-sdk');
  const pkg = JSON.parse(readFileSync(join(pkgDir, 'package.json'), 'utf8'));
  assert.equal(pkg.name, '@anthropic-ai/claude-agent-sdk');
  assert.equal(pkg.version, claudeSDKVersion);
  const { query } = await import(pathToFileURL(join(pkgDir, 'sdk.mjs')).href);
  const controller = new AbortController();
  const deadline = setTimeout(() => controller.abort(), 20_000);
  let release;
  const promptQueue = (async function* () {
    while (!controller.signal.aborted) {
      const row = await new Promise((done) => { release = done; });
      if (!row) return;
      yield row;
    }
  })();
  const binding = { workspace: process.cwd(), session: sid, model };
  // Real-runtime negative control: don't give a prompt to a session whose
  // model is actually configured with a tool. The same preflight must reject it.
  const negative = new AbortController();
  const blocked = query({
    prompt: (async function* () {
      await new Promise((done) => negative.signal.addEventListener('abort', done, { once: true }));
    })(),
    options: {
      ...claudeReplyOptions({ ...binding, controller: negative }),
      sessionId: '2c63219d-99af-49e8-87d1-6e5b8dfb19f3',
      tools: ['Read'],
      disallowedTools: [],
    },
  });
  try {
    await assert.rejects(attestClaudeQuery(blocked, model), /empty model tool/);
  } finally {
    negative.abort();
    blocked.close();
  }
  const q = query({ prompt: promptQueue, options: claudeReplyOptions({ ...binding, controller }) });
  controller.signal.addEventListener('abort', () => release?.(null), { once: true });
  try {
    await attestClaudeQuery(q, model);
    for (const [idx, id] of inputIDs.entries()) {
      let started;
      release(claudeWakeInput(sid, id, '/help fixture ' + idx));
      const { turn, reply } = await readClaudeWakeTurn(q, { ...binding, id }, (v) => { started = v; });
      assert.equal(turn, 'msg_fixture_' + (idx + 1));
      assert.equal(started, turn);
      assert.equal(reply, 'fixture reply ' + (idx + 1));
    }
  } finally {
    controller.abort();
    q.close();
    clearTimeout(deadline);
  }
}

function frames(n) {
  const data = [
    { type: 'message_start', message: {
      id: 'msg_fixture_' + n, type: 'message', role: 'assistant', model, content: [],
      stop_reason: null, stop_sequence: null, usage: { input_tokens: 2, output_tokens: 0 },
    } },
    { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } },
    { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'fixture reply ' + n } },
    { type: 'content_block_stop', index: 0 },
    { type: 'message_delta', delta: { stop_reason: 'end_turn', stop_sequence: null }, usage: { output_tokens: 4 } },
    { type: 'message_stop' },
  ];
  return data.map((f) => ['event: ' + f.type, 'data: ' + JSON.stringify(f), '', ''].join('\n')).join('');
}

if (process.argv[2] === 'fixture-child') {
  await runChild();
} else {
  test('Claude native process attests isolation and correlates two local turns', {
    skip: process.platform !== 'darwin' || !prefix,
    timeout: 25_000,
  }, async () => {
    assert.ok(isAbsolute(prefix), 'Use an absolute path to an isolated SDK prefix');
    const root = realpathSync(mkdtempSync(join(tmpdir(), 'goosecab-claude-test-')));
    const home = join(root, 'home');
    const workspace = join(root, 'workspace');
    mkdirSync(home, { mode: 0o700 });
    mkdirSync(workspace, { mode: 0o700 });
    let requests = 0;
    let serverError;
    const server = createServer(async (req, res) => {
      try {
        assert.equal(req.method, 'POST');
        assert.match(req.url, /^\/v1\/messages(?:\?beta=true)?$/);
        assert.equal(req.headers['x-api-key'], 'local-fixture-not-a-credential');
        let body = '';
        for await (const chunk of req) {
          body += chunk;
          assert.ok(body.length <= 128 * 1024);
        }
        const value = JSON.parse(body);
        assert.equal(value.model, model);
        assert.equal(value.stream, true);
        assert.deepEqual(value.tools ?? [], []);
        assert.deepEqual(value.mcp_servers ?? [], []);
        const n = ++requests;
        assert.ok(n <= 2);
        const inbound = value.messages.findLast((m) => m.role === "user");
        assert.equal(inbound.role, 'user');
        const prompt = typeof inbound.content === 'string' ? inbound.content : inbound.content.map((x) => x.text).join('');
        assert.equal(prompt, 'GooseCab message:\n/help fixture ' + (n - 1));
        res.writeHead(200, { 'Content-Type': 'text/event-stream' }).end(frames(n));
      } catch (err) {
        serverError ??= err;
        res.writeHead(400, { 'Content-Type': 'application/json' }).end('{"type":"error","error":{"type":"invalid_request_error","message":"fixture rejected"}}');
      }
    });
    await new Promise((resolve, reject) => {
      server.once('error', reject);
      server.listen(0, '127.0.0.1', resolve);
    });
    try {
      const port = server.address().port;
      const policy = `(version 1)(allow default)(deny network*)(allow network-outbound (remote ip "localhost:${port}"))`;
      const child = spawn('/usr/bin/sandbox-exec', ['-p', policy, process.execPath, fileURLToPath(import.meta.url), 'fixture-child'], {
        cwd: workspace, stdio: ['ignore', 'ignore', 'pipe'],
        env: { HOME: home, XDG_CONFIG_HOME: join(home, 'config'), TMPDIR: home,
          PATH: '/usr/bin:/bin', DISABLE_TELEMETRY: '1', CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC: '1',
          ANTHROPIC_BASE_URL: 'http://127.0.0.1:' + port, ANTHROPIC_API_KEY: 'local-fixture-not-a-credential',
          GOOSECAB_CLAUDE_SDK_PREFIX: prefix },
      });
      const kill = setTimeout(() => child.kill('SIGKILL'), 22_000);
      let log = '';
      child.stderr.on('data', (chunk) => { if (log.length < 4096) log += chunk; });
      try {
        const code = await new Promise((resolve, reject) => {
          child.once('error', reject);
          child.once('close', resolve);
        });
        if (serverError) throw serverError;
        assert.equal(code, 0, log);
        assert.equal(requests, 2, 'preflight sent no model request');
      } finally {
        clearTimeout(kill);
      }
    } finally {
      server.closeAllConnections();
      await new Promise((resolve) => server.close(resolve));
      rmSync(root, { recursive: true, force: true });
    }
  });
}
