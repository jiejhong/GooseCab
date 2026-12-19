import assert from 'node:assert/strict';
import test from 'node:test';
import { museSessionToolEcho } from '../scripts/wake-muse-qualify.mjs';

test('Muse qualification requires two explicit empty echoes on the bound session', () => {
  const session = { sessionId: 'bound-session' };
  assert.equal(museSessionToolEcho({ session, appliedBuiltInTools: [], admittedSessionMcpServers: [] }, 'bound-session'), 'empty-session-echoes');
  assert.equal(museSessionToolEcho({ session, appliedBuiltInTools: [], admittedSessionMcpServers: [] }, 'different-session'), 'session-binding-mismatch');
  assert.equal(museSessionToolEcho({ session, admittedSessionMcpServers: [] }, 'bound-session'), 'built-in-attestation-missing');
  assert.equal(museSessionToolEcho({ session, appliedBuiltInTools: ['read_file'], admittedSessionMcpServers: [] }, 'bound-session'), 'built-in-inventory-not-empty');
  assert.equal(museSessionToolEcho({ session, appliedBuiltInTools: [] }, 'bound-session'), 'session-mcp-attestation-missing');
  assert.equal(museSessionToolEcho({ session, appliedBuiltInTools: [], admittedSessionMcpServers: null }, 'bound-session'), 'session-mcp-inventory-not-empty');
  assert.equal(museSessionToolEcho({ session, appliedBuiltInTools: [], admittedSessionMcpServers: ['external'] }, 'bound-session'), 'session-mcp-inventory-not-empty');
});
