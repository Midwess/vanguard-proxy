// Vite integration is intentionally tested without importing Vite. The package keeps Vite
// optional, while the plugin still exposes the hooks Vite's runtime consumes.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { vanguardVite } from '../src/vite.js';
import { ordersVerifier } from './support.js';

test('vanguardVite exposes a Vite-compatible plugin without a Vite runtime dependency', () => {
  const plugin = vanguardVite(ordersVerifier(), { port: 8080 });
  assert.equal(plugin.name, 'vanguard:vite');
  assert.equal(plugin.apply, 'serve');
  assert.equal(plugin.config().server.host, '127.0.0.1');
  assert.equal(typeof plugin.configureServer, 'function');
  assert.equal(typeof plugin.closeBundle, 'function');
});
