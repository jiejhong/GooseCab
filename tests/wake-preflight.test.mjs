import assert from 'node:assert/strict';
import test from 'node:test';
import { claudeProbeOptions, museHandshake } from '../scripts/wake-runtime-preflight.mjs';

test('Claude warmup disables builtin tools, MCP, settings discovery and unsandboxed fallback', () => {
  const options = claudeProbeOptions('/placeholder-empty-workspace', new AbortController());
  assert.deepEqual(options.tools, []);
  assert.deepEqual(options.mcpServers, {});
  assert.equal(options.strictMcpConfig, true);
  assert.deepEqual(options.settingSources, []);
  assert.deepEqual(options.plugins, []);
  assert.deepEqual(options.skills, []);
  assert.equal(options.permissionMode, 'dontAsk');
  assert.equal(options.permissionPrompts, 'none');
  assert.deepEqual(options.sandbox, { enabled: true, failIfUnavailable: true });
});

test('Muse MSP preflight rejects wrong schema, capabilities, or non-isolated home', () => {
  const root = '/isolated-probe';
  const handshake = {
    serverInfo: { name: 'muse-session-server', version: '1.4.28' },
    schema: { version: 1, fingerprint: 'sha256:' + 'f'.repeat(64) },
    museHome: root + '/.muse',
    experimentalApi: false,
    grantedCapabilities: [],
  };
  assert.deepEqual(museHandshake(handshake, root), { version: '1.4.28', schema: 1, sandboxAvailable: false });
  const released = { ...handshake, serverInfo: { name: 'muse', version: '1.5.1' } };
  assert.deepEqual(museHandshake(released, root), { version: '1.5.1', schema: 1, sandboxAvailable: false });
  for (const override of [
    { museHome: '/unrelated/.muse' },
    { museHome: root + '-other/.muse' },
    { schema: { ...handshake.schema, version: 2 } },
    { grantedCapabilities: ['userShell'] },
    { experimentalApi: true },
  ]) assert.throws(() => museHandshake({ ...handshake, ...override }, root));
});
