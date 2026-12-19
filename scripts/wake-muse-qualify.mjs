// No-model qualification of the native Muse session-level tool contract.
// This probe has no Gateway client, never submits a turn, and never permits
// registration. The vendor executable must be supplied explicitly.
import { spawn } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { createReadStream, mkdtempSync, mkdirSync, realpathSync, rmSync, statSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, sep } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';

const expected = {
  version: '1.5.1',
  sha256: 'b412695ab374939b701bec2811f934e14effdcc2a784968e45aa044fcdd159f1',
  bytes: 537735168,
  schema: 'sha256:33703b4303bfe0605a52bb2b29607a34709f1cc25acc4e429b320079c97759d2',
};

export function museSessionToolEcho(result, expectedSessionId) {
  if (typeof expectedSessionId !== 'string' || !expectedSessionId || result?.session?.sessionId !== expectedSessionId) return 'session-binding-mismatch';
  if (!Object.hasOwn(result, 'appliedBuiltInTools')) return 'built-in-attestation-missing';
  if (!Array.isArray(result.appliedBuiltInTools) || result.appliedBuiltInTools.length !== 0) return 'built-in-inventory-not-empty';
  if (!Object.hasOwn(result, 'admittedSessionMcpServers')) return 'session-mcp-attestation-missing';
  if (!Array.isArray(result.admittedSessionMcpServers) || result.admittedSessionMcpServers.length !== 0) return 'session-mcp-inventory-not-empty';
  return 'empty-session-echoes';
}

function uuid7() {
  const raw = randomBytes(16);
  raw.writeUIntBE(Date.now(), 0, 6);
  raw[6] = (raw[6] & 0x0f) | 0x70;
  raw[8] = (raw[8] & 0x3f) | 0x80;
  const hex = raw.toString('hex');
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20)].join('-');
}

async function verifyBinary(path) {
  if (process.platform !== 'darwin' || process.arch !== 'arm64' || !path?.startsWith('/')) throw new Error('use an absolute path to the pinned ARM64 macOS native binary');
  const real = realpathSync(path);
  const stat = statSync(real);
  if (!stat.isFile() || stat.size !== expected.bytes) throw new Error('native Muse binary size did not match');
  const digest = createHash('sha256');
  for await (const chunk of createReadStream(real)) digest.update(chunk);
  if (digest.digest('hex') !== expected.sha256) throw new Error('native Muse binary SHA-256 did not match');
  return real;
}

async function qualify(binary) {
  const path = await verifyBinary(binary);
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'goosecab-muse-attest-')));
  const home = join(root, 'home'), workspace = join(root, 'empty');
  mkdirSync(home, { mode: 0o700 });
  mkdirSync(workspace, { mode: 0o700 });
  const child = spawn('/usr/bin/sandbox-exec', ['-p', '(version 1) (allow default) (deny network*)', path, 'serve'], {
    cwd: workspace,
    env: {
      HOME: home, PATH: '/usr/bin:/bin', TMPDIR: root,
      XDG_CONFIG_HOME: join(home, '.config'), XDG_DATA_HOME: join(home, '.local', 'share'),
      XDG_STATE_HOME: join(home, '.local', 'state'), XDG_CACHE_HOME: join(home, '.cache'),
      TBH_CREDENTIAL_BACKEND: 'file', TBH_DISABLE_TELEMETRY: '1', DISABLE_TELEMETRY: '1',
    },
    stdio: ['pipe', 'pipe', 'ignore'],
  });
  let failed = false;
  const exited = new Promise(resolve => {
    child.on('error', () => { failed = true; });
    child.once('close', resolve);
  });
  child.stdin.on('error', () => {});
  const input = createInterface({ input: child.stdout, crlfDelay: Infinity });
  const rows = input[Symbol.asyncIterator]();
  const timer = setTimeout(() => child.kill('SIGKILL'), 20_000);
  let last = 0;
  const send = frame => child.stdin.write(JSON.stringify({ jsonrpc: '2.0', ...frame }) + '\n');
  async function request(method, params) {
    const id = ++last;
    send({ id, method, params });
    for (;;) {
      const row = await rows.next();
      if (row.done || failed) throw new Error('native Muse exited before answering qualification request');
      if (Buffer.byteLength(row.value) > 256 * 1024) throw new Error('native Muse reply exceeded qualification limit');
      const answer = JSON.parse(row.value);
      if (answer.jsonrpc !== '2.0') throw new Error('invalid native Muse JSON-RPC envelope');
      if (answer.id === id) return answer;
      if (Object.hasOwn(answer, 'id')) throw new Error('unexpected native Muse request or response');
    }
  }
  try {
    const init = await request('initialize', {
      clientInfo: { name: 'goosecab_muse_qualification', version: '1.0.0' },
      capabilities: { experimentalApi: true },
    });
    const hello = init.result;
    if (hello?.serverInfo?.name !== 'muse' || hello.serverInfo.version !== expected.version ||
        hello.schema?.version !== 1 || hello.schema.fingerprint !== expected.schema || hello.schema.compatibilityEpoch !== 2 ||
        typeof hello.museHome !== 'string' || !hello.museHome.startsWith(home + sep) ||
        !Array.isArray(hello.grantedCapabilities) || hello.grantedCapabilities.length !== 0 ||
        hello.experimentalApi !== true) {
      throw new Error('native Muse did not prove the pinned experimental MSP identity and isolation');
    }
    send({ method: 'initialized' });
    const cases = {};
    for (const [key, config] of [
      ['builtInOnly', { allowedBuiltInTools: [] }],
      ['sessionMcpOnly', { mcpServers: {}, admitSessionMcpServers: true }],
      ['combined', { allowedBuiltInTools: [], mcpServers: {}, admitSessionMcpServers: true }],
      ['control', {}],
    ]) {
      const id = uuid7();
      const session = await request('session/start', {
        commandId: uuid7(), sessionId: id, workspaceRoot: workspace, config,
      });
      const serverReason = session.error?.data?.reason;
      cases[key] = session.error ? {
        status: 'rejected',
        ...(Number.isInteger(session.error.code) ? { code: session.error.code } : {}),
        ...(['built_in_tool_restriction_unserved', 'session_mcp_admission_unserved'].includes(serverReason) ? { reason: serverReason } : {}),
      } : {
        status: key === 'control' && session.result?.session?.sessionId === id ? 'bound' : museSessionToolEcho(session.result, id),
      };
    }
    return {
      version: expected.version,
      schema: expected.schema,
      sandboxAvailable: hello.sandboxAvailability === 'available',
      cases,
      registration: 'blocked',
    };
  } finally {
    clearTimeout(timer);
    input.close();
    child.stdin.end();
    child.kill('SIGKILL');
    await exited;
    rmSync(root, { recursive: true, force: true });
  }
}

function mainFile() {
  if (!process.argv[1]) return false;
  try { return realpathSync(process.argv[1]) === fileURLToPath(import.meta.url); }
  catch { return false; }
}
if (mainFile()) {
  const args = process.argv.slice(2);
  Promise.resolve().then(() => {
    if (args.length !== 1) throw new Error('use wake-muse-qualify.mjs /absolute/path/to/native-muse-executable');
    return qualify(args[0]);
  }).then(result => {
    console.log(JSON.stringify(result));
  }).catch(reason => {
    console.log(JSON.stringify({ registration: 'blocked', reason: reason.message }));
  }).finally(() => {
    process.exitCode = 2;
  });
}
