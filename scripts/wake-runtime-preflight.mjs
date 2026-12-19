// Isolated no-model probes. These paths have no Gateway client or credentials.
import { spawn, spawnSync } from 'node:child_process';
import { mkdtempSync, mkdirSync, readFileSync, realpathSync, rmSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { join, resolve, sep } from 'node:path';
import { tmpdir } from 'node:os';
import { fileURLToPath, pathToFileURL } from 'node:url';

const thisFile = fileURLToPath(import.meta.url);
const claudePin = '0.3.340';

export function claudeProbeOptions(workspace, signal) {
  return {
    cwd: workspace,
    abortController: signal,
    tools: [],
    settingSources: [],
    skills: [],
    mcpServers: {},
    plugins: [],
    strictMcpConfig: true,
    permissionMode: 'dontAsk',
    permissionPrompts: 'none',
    persistSession: false,
    sandbox: { enabled: true, failIfUnavailable: true },
  };
}

export function museHandshake(result, tempHome) {
  const museHome = result?.museHome;
  const version = result?.serverInfo?.version;
  const childHome = typeof museHome === 'string' ? resolve(museHome) : '';
  if (!['muse', 'muse-session-server'].includes(result?.serverInfo?.name) ||
      typeof version !== 'string' || !/^\d+\.\d+\.\d+$/.test(version) ||
      !childHome.startsWith(tempHome + sep) ||
      result?.schema?.version !== 1 || !/^sha256:[0-9a-f]{64}$/.test(result?.schema?.fingerprint ?? '') ||
      result?.experimentalApi !== false || !Array.isArray(result?.grantedCapabilities) || result.grantedCapabilities.length) {
    throw new Error('Muse MSP did not prove stable v1 with an isolated home and zero connection capabilities');
  }
  return { version, schema: result.schema.version, sandboxAvailable: result.sandboxAvailability === 'available' };
}

function isolatedEnv(home) {
  return {
    HOME: home,
    PATH: process.env.PATH ?? '/usr/bin:/bin',
    XDG_CONFIG_HOME: join(home, '.config'),
    XDG_DATA_HOME: join(home, '.local', 'share'),
    XDG_STATE_HOME: join(home, '.local', 'state'),
    XDG_CACHE_HOME: join(home, '.cache'),
    TMPDIR: home,
    LANG: 'C.UTF-8',
    TBH_CREDENTIAL_BACKEND: 'file',
    TBH_DISABLE_TELEMETRY: '1',
    DISABLE_TELEMETRY: '1',
  };
}

function receive(rows, id) {
  return (async () => {
    for await (const line of rows) {
      if (Buffer.byteLength(line) > 256 * 1024) throw new Error('Muse reply exceeded probe size');
      const message = JSON.parse(line);
      if (message.jsonrpc !== '2.0') throw new Error('invalid Muse JSON-RPC envelope');
      if (message.id !== id) continue;
      if (message.error || !message.result) throw new Error('Muse rejected the no-model probe');
      return message.result;
    }
    throw new Error('Muse serve exited before the no-model probe completed');
  })();
}

async function probeMuse(home, workspace) {
  const child = spawn('muse', ['serve'], { cwd: workspace, env: isolatedEnv(home), stdio: ['pipe', 'pipe', 'ignore'] });
  const failure = new Promise((_, reject) => child.once('error', () => reject(new Error('Muse Code CLI is unavailable'))));
  const closed = new Promise((done) => child.once('close', done));
  child.stdin.on('error', () => {});
  const rows = createInterface({ input: child.stdout, crlfDelay: Infinity });
  const send = (message) => child.stdin.write(JSON.stringify({ jsonrpc: '2.0', ...message }) + '\n');
  const wait = rows[Symbol.asyncIterator]();
  let timeout;
  try {
    const deadline = new Promise((_, reject) => {
      timeout = setTimeout(() => reject(new Error('Muse serve initialization timed out')), 12000);
    });
    send({ id: 1, method: 'initialize', params: { clientInfo: { name: 'goosecab_probe', version: '1.0.0' } } });
    const init = await Promise.race([receive(wait, 1), failure, deadline]);
    const facts = museHandshake(init, home);
    send({ method: 'initialized' });
    // Connection capabilities do not describe model tools. In stable MSP v1,
    // session/start can select a predefined profile, but the wire does not
    // attest a tool-empty effective profile. Do not create a session or turn.
    return { runtime: 'muse', handshake: 'passed', ...facts, registration: 'blocked', reason: 'effective empty model toolset not attested' };
  } finally {
    clearTimeout(timeout);
    rows.close();
    child.stdin.end();
    child.kill();
    const timer = setTimeout(() => child.kill('SIGKILL'), 2000);
    try { await closed; } finally { clearTimeout(timer); }
  }
}

async function probeClaudeChild(workspace, prefix) {
  const pkgDir = join(prefix, 'node_modules', '@anthropic-ai', 'claude-agent-sdk');
  let sdk;
  try {
    const pkg = JSON.parse(readFileSync(join(pkgDir, 'package.json'), 'utf8'));
    if (pkg.name !== '@anthropic-ai/claude-agent-sdk' || pkg.version !== claudePin) {
      throw new Error('different Claude Agent SDK release');
    }
    sdk = await import(pathToFileURL(join(pkgDir, 'sdk.mjs')).href);
  } catch {
    throw new Error('the isolated prefix does not provide the pinned Claude Agent SDK');
  }
  const controller = new AbortController();
  const options = claudeProbeOptions(workspace, controller);
  let warm;
  try {
    warm = await sdk.startup({ options, initializeTimeoutMs: 12000 });
  } catch {
    throw new Error('Claude Agent SDK could not initialize the isolated sandboxed process');
  } finally {
    warm?.close();
    controller.abort();
  }
  // WarmQuery exposes neither an effective tool inventory nor a bound-turn
  // receipt until it is used. An isolated startup is not registration proof.
  return { runtime: 'claude', sdk: claudePin, handshake: 'passed', registration: 'blocked', reason: 'effective tool inventory and bound turn not attested' };
}

async function main(args) {
  const [runtime, prefix, workspace] = args;
  if (runtime === 'claude-child' && prefix && workspace) {
    return probeClaudeChild(workspace, prefix);
  }
  if ((runtime !== 'claude' && runtime !== 'muse') || (runtime === 'claude' && !prefix) || workspace) {
    throw new Error('use muse or claude <dedicated-npm-prefix>');
  }
  const root = realpathSync(mkdtempSync(join(tmpdir(), 'goosecab-runtime-probe-')));
  const home = join(root, 'home');
  const empty = join(root, 'empty');
  mkdirSync(home, { mode: 0o700 });
  mkdirSync(empty, { mode: 0o700 });
  try {
    if (runtime === 'muse') return await probeMuse(home, empty);
    const result = spawnSync(process.execPath, [thisFile, 'claude-child', resolve(prefix), empty], {
      cwd: empty, env: isolatedEnv(home), encoding: 'utf8', timeout: 20000, maxBuffer: 128 * 1024,
      stdio: ['ignore', 'pipe', 'ignore'],
    });
    if (result.error || !result.stdout) {
      throw new Error('Claude Agent SDK preflight child did not return a result');
    }
    return JSON.parse(result.stdout);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

function isDirectInvocation() {
  try {
    // Node may canonicalize import.meta.url while leaving a symlink in argv[1].
    return Boolean(process.argv[1] && realpathSync(process.argv[1]) === realpathSync(thisFile));
  } catch {
    // Importers can supply argv[1] values that don't identify a file.
    return false;
  }
}

if (isDirectInvocation()) {
  main(process.argv.slice(2)).then((result) => {
    console.log(JSON.stringify(result));
    process.exitCode = 2; // A no-model probe can never authorize live registration.
  }).catch((error) => {
    console.log(JSON.stringify({ handshake: 'blocked', registration: 'blocked', reason: error.message }));
    process.exitCode = 2;
  });
}
