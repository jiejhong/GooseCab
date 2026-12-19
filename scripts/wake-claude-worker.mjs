// Private Claude worker. The Linux launcher runs this in a filesystem and
// network namespace. This process never receives an Anthropic or Gateway key.
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, request } from 'node:http';
import { pathToFileURL } from 'node:url';
import { createInterface } from 'node:readline';
import {
  attestClaudeQuery, claudeReplyOptions, claudeSDKVersion, claudeWakeInput, readClaudeWakeTurn,
} from './wake-claude-reply.mjs';

const [session, model, mode] = process.argv.slice(2);
if ((mode !== 'new' && mode !== 'resume') || process.env.HOME !== '/home/wake' ||
    process.cwd() !== '/workspace') throw new Error('requires private Claude worker namespace');

const pkgRoot = '/sdk/node_modules/@anthropic-ai/claude-agent-sdk/';
const pkg = JSON.parse(readFileSync(pkgRoot + 'package.json', 'utf8'));
if (pkg.name !== '@anthropic-ai/claude-agent-sdk' || pkg.version !== claudeSDKVersion) {
  throw new Error('requires pinned official Claude Agent SDK');
}

// The only reachable TCP listener is internal to the unshared namespace.
// Forward raw SDK traffic to the parent's single-request, tool-free gate.
const proxy = createServer((req, res) => {
  if (req.method !== 'POST' || (req.url !== '/v1/messages' && req.url !== '/v1/messages?beta=true')) {
    res.writeHead(404).end(); return;
  }
  const upstream = request({ socketPath: '/relay/provider.sock', method: 'POST', path: req.url,
    headers: {
      'content-type': 'application/json',
      ...(req.headers['anthropic-beta'] ? { 'anthropic-beta': req.headers['anthropic-beta'] } : {}),
    } }, (remote) => {
    res.writeHead(remote.statusCode, { 'content-type': remote.headers['content-type'] ?? 'application/json' });
    remote.pipe(res);
  });
  upstream.on('error', () => { if (!res.headersSent) res.writeHead(502); res.end(); });
  res.on('close', () => upstream.destroy());
  req.pipe(upstream);
});
proxy.listen(0, '127.0.0.1');
await once(proxy, 'listening');
process.env.ANTHROPIC_BASE_URL = 'http://127.0.0.1:' + proxy.address().port;
process.env.ANTHROPIC_API_KEY = 'wake-local-relay-not-a-credential';
const { query, getSessionInfo } = await import(pathToFileURL(pkgRoot + 'sdk.mjs').href);
const controller = new AbortController();
const options = claudeReplyOptions({ session, model, workspace: '/workspace', controller });
options.persistSession = true;
if (mode === 'resume') {
  const info = await getSessionInfo(session, { dir: '/workspace' });
  if (info?.sessionId !== session || info.cwd !== '/workspace' || !info.fileSize) {
    throw new Error('saved Claude transcript is absent or outside the bound workspace');
  }
  delete options.sessionId;
  options.resume = session;
}
let release;
const prompt = (async function* () {
  while (!controller.signal.aborted) {
    const item = await new Promise((resolve) => { release = resolve; });
    if (!item) return;
    yield item;
  }
})();
const q = query({ prompt, options });
controller.signal.addEventListener('abort', () => release?.(null), { once: true });
const input = createInterface({ input: process.stdin, crlfDelay: Infinity });
const emit = (frame) => console.log(JSON.stringify({ ...frame, session }));
let armed = false;
try {
  for await (const line of input) {
    if (Buffer.byteLength(line) > 128 * 1024) throw new Error('oversize worker record');
    const req = JSON.parse(line);
    if (req.session !== session) throw new Error('wrong worker session');
    if (req.op === 'ready') {
      await attestClaudeQuery(q, model);
      armed = true;
      emit({ kind: 'ready' });
    } else if (req.op === 'start' && armed && release) {
      armed = false;
      release(claudeWakeInput(session, req.input, 'Wake input ' + req.input + '\n' + req.body));
      const done = await readClaudeWakeTurn(q, { session, model, workspace: '/workspace', id: req.input },
        (turn) => emit({ kind: 'started', input: req.input, turn }));
      emit({ kind: 'complete', input: req.input, ...done });
    } else {
      throw new Error('unattested worker request');
    }
  }
} catch {
  process.exitCode = 2;
} finally {
  controller.abort();
  q.close();
  input.close();
  proxy.closeAllConnections();
  proxy.close();
}
