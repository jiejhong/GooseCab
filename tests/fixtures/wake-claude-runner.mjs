// This fixture is not an executable production adapter. Its launcher supplies
// an outer network sandbox, one fake local provider, and an empty sandbox home.
import { readFileSync, realpathSync } from 'node:fs';
import { isAbsolute, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createInterface } from 'node:readline';
import { connect } from 'node:net';
import {
  attestClaudeQuery, claudeReplyOptions, claudeSDKVersion, claudeWakeInput, readClaudeWakeTurn,
} from '../../scripts/wake-claude-reply.mjs';

const model = 'claude-opus-5-5';
const [prefix, session, forbiddenPort] = process.argv.slice(2);
if (!/^[1-9]\d{0,4}$/.test(forbiddenPort ?? '') || !isAbsolute(prefix ?? '') || !/^http:\/\/127\.0\.0\.1:[1-9]\d{0,4}$/.test(process.env.ANTHROPIC_BASE_URL ?? '') ||
    process.env.ANTHROPIC_API_KEY !== 'goosecab-fixture-not-a-credential' ||
    !process.env.HOME || process.env.HOME !== process.env.TMPDIR) throw new Error('isolated fixture settings required');

// Positive proof the outer sandbox is active: a second listening port,
// owned by the harness, must be inaccessible to this process.
await new Promise((resolve, reject) => {
  const s = connect({ host: '127.0.0.1', port: Number(forbiddenPort) });
  s.once('connect', () => { s.destroy(); reject(new Error('outer sandbox allowed a second loopback port')); });
  s.once('error', (e) => {
    if (e.code === 'EPERM' || e.code === 'EACCES') resolve();
    else reject(new Error('cannot prove the outer sandbox blocked the canary'));
  });
});
const directory = join(prefix, 'node_modules', '@anthropic-ai', 'claude-agent-sdk');
const pkg = JSON.parse(readFileSync(join(directory, 'package.json'), 'utf8'));
if (pkg.name !== '@anthropic-ai/claude-agent-sdk' || pkg.version !== claudeSDKVersion) {
  throw new Error('requires pinned official Claude fixture SDK');
}
const { query } = await import(pathToFileURL(join(directory, 'sdk.mjs')).href);
const controller = new AbortController();
const workspace = realpathSync(process.cwd());
let release;
const rows = (async function* () {
  while (!controller.signal.aborted) {
    const row = await new Promise((done) => { release = done; });
    if (!row) return;
    yield row;
  }
})();
const q = query({ prompt: rows, options: claudeReplyOptions({ workspace, controller, session, model }) });
controller.signal.addEventListener('abort', () => release?.(null), { once: true });
const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
let attested = false;
const reply = (frame) => console.log(JSON.stringify({ ...frame, session }));
try {
  for await (const line of input) {
    if (Buffer.byteLength(line) > 128 * 1024) throw new Error('oversize fixture request');
    const req = JSON.parse(line);
    if (req.session !== session) throw new Error('wrong fixture session');
    if (req.op === 'ready') {
      await attestClaudeQuery(q, model);
      attested = true;
      reply({ kind: 'ready' });
    } else if (req.op === 'start' && attested) {
      attested = false;
      release(claudeWakeInput(session, req.input, req.body));
      const done = await readClaudeWakeTurn(q, { session, workspace, model, id: req.input },
        (turn) => reply({ kind: 'started', input: req.input, turn }));
      reply({ kind: 'complete', input: req.input, ...done });
    } else {
      throw new Error('fixture protocol or attestation missing');
    }
  }
} finally {
  controller.abort();
  q.close();
  input.close();
}
