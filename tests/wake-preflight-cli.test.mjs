import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdtempSync, rmSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { fileURLToPath } from 'node:url';

test('invoking preflight through a symlink does not silently report success', () => {
  const temp = mkdtempSync(join(tmpdir(), 'goosecab-preflight-link-'));
  try {
    const entry = join(temp, 'wake-runtime-preflight.mjs');
    symlinkSync(fileURLToPath(new URL('../scripts/wake-runtime-preflight.mjs', import.meta.url)), entry);
    const run = spawnSync(process.execPath, [entry, 'invalid-runtime'], { encoding: 'utf8', timeout: 5000 });
    assert.ifError(run.error);
    assert.equal(run.status, 2, run.stderr);
    assert.equal(JSON.parse(run.stdout).registration, 'blocked');
  } finally {
    rmSync(temp, { recursive: true, force: true });
  }
});
