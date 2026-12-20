import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import test from 'node:test';
import ts from 'typescript';

// Loads the real proxy-scope helper module (TypeScript) for execution in node.
const source = readFileSync(new URL('../utils/proxy-scope.ts', import.meta.url), 'utf8');
const { outputText } = ts.transpileModule(source, {
  compilerOptions: { module: ts.ModuleKind.CommonJS, target: ts.ScriptTarget.ES2023 },
});
const module = { exports: {} };
new Function('exports', 'module', outputText)(module.exports, module);
const { resolveEffectiveChannelProxy, buildProxyConfigInput, shouldSaveInstanceOverrideOnCreate } = module.exports;

test('instance override wins over the shared channel proxy', () => {
  const effective = resolveEffectiveChannelProxy(
    { proxy: { type: 'disabled' }, hasPassword: false },
    { type: 'url', url: 'socks5h://10.20.20.1:8443', username: 'ma', password: 'ma' }
  );
  assert.equal(effective.source, 'instance');
  assert.deepEqual(effective.proxy, { type: 'disabled' });
});

test('without an instance override the shared channel proxy is used', () => {
  const shared = { type: 'url', url: 'socks5h://10.20.20.1:8443', username: 'ma', password: 'ma' };
  const effective = resolveEffectiveChannelProxy(null, shared);
  assert.equal(effective.source, 'shared');
  assert.equal(effective.proxy.url, shared.url);
  assert.equal(effective.hasPassword, true);
});

test('a channel without any proxy falls back to the environment default', () => {
  const effective = resolveEffectiveChannelProxy(undefined, undefined);
  assert.equal(effective.source, 'shared');
  assert.deepEqual(effective.proxy, { type: 'environment' });
});

test('blank saved passwords are omitted so the backend keeps the stored secret', () => {
  assert.deepEqual(buildProxyConfigInput({ type: 'url', url: 'socks5h://10.20.20.1:8443', username: 'ma', password: '' }), {
    type: 'url',
    url: 'socks5h://10.20.20.1:8443',
    username: 'ma',
    password: undefined,
    disableConnectionReuse: undefined,
  });
  assert.deepEqual(buildProxyConfigInput({ type: 'disabled' }), { type: 'disabled' });
  assert.deepEqual(buildProxyConfigInput({ type: 'environment' }), { type: 'environment' });
});

test('creating a channel only writes an instance override for non-environment choices', () => {
  assert.equal(shouldSaveInstanceOverrideOnCreate({ type: 'environment' }), false);
  assert.equal(shouldSaveInstanceOverrideOnCreate({ type: 'disabled' }), true);
  assert.equal(shouldSaveInstanceOverrideOnCreate({ type: 'url', url: 'socks5://127.0.0.1:40000' }), true);
});

test('the page proxy dialog saves to the instance override API, never updateChannel settings', () => {
  const dialog = readFileSync(new URL('../components/channels-proxy-dialog.tsx', import.meta.url), 'utf8');
  assert.match(dialog, /saveInstanceProxy\.mutateAsync\(/);
  assert.match(dialog, /deleteInstanceProxy\.mutateAsync\(/);
  const instanceBranch = dialog.slice(
    dialog.indexOf('if (instanceScoped) {'),
    dialog.indexOf('} else {', dialog.indexOf('if (instanceScoped) {'))
  );
  assert.match(instanceBranch, /saveInstanceProxy\.mutateAsync/);
  assert.doesNotMatch(instanceBranch, /updateChannel\.mutateAsync/);
  assert.match(dialog, /instanceScoped \? instanceProxy : null/);
});

test('the create dialog saves the proxy as an instance override after creating the channel', () => {
  const action = readFileSync(new URL('../components/channels-action-dialog.tsx', import.meta.url), 'utf8');
  assert.match(action, /proxy: instanceScoped \? null : proxyConfig/);
  assert.match(action, /if \(instanceScoped && createdChannel && shouldSaveInstanceOverrideOnCreate\(proxyConfig\)\)/);
  assert.match(action, /saveInstanceProxy\.mutateAsync\(/);
});
