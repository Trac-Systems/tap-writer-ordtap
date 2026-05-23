import test from 'node:test';
import assert from 'node:assert/strict';
import { generateTapReaderCoverage } from '../tools/generate-tap-reader-coverage.mjs';

test('tap-reader coverage generator inventories routes, commands, protocol methods, and key reads', async () => {
  const coverage = await generateTapReaderCoverage();

  assert.ok(coverage.rest.length >= 250, `unexpected REST route count: ${coverage.rest.length}`);
  assert.ok(
    coverage.websocket.length >= 110,
    `unexpected WebSocket command count: ${coverage.websocket.length}`
  );
  assert.ok(
    coverage.tapProtocol.count >= 150,
    `unexpected TapProtocol method count: ${coverage.tapProtocol.count}`
  );

  const restRoutes = new Set(coverage.rest.map(route => route.route));
  assert.equal(restRoutes.has('/getBalance/:address/:ticker'), true);
  assert.equal(restRoutes.has('/getLock/:lock_id'), true);
  assert.equal(restRoutes.has('/getSaleStatus/:authority_id'), true);

  const commands = new Set(coverage.websocket.map(command => command.command));
  assert.equal(commands.has('balance'), true);
  assert.equal(commands.has('privilegeAuthIsVerified'), true);
  assert.equal(commands.has('redeemList'), true);

  const methods = new Map(coverage.tapProtocol.methods.map(method => [method.name, method]));
  assert.equal(methods.has('getBalance'), true);
  assert.equal(methods.has('getLock'), true);
  assert.equal(methods.has('getSaleStatus'), true);
  assert.deepEqual(missingTapProtocolReferences(coverage, methods), []);

  const privilegeAuthCommand = coverage.websocket.find(command => {
    return command.command === 'privilegeAuthIsVerified';
  });
  assert.ok(privilegeAuthCommand);
  assert.deepEqual(privilegeAuthCommand.methods, ['getPrivilegeAuthorityIsVerified']);

  const balanceRoute = coverage.rest.find(route => route.route === '/getBalance/:address/:ticker');
  assert.ok(balanceRoute.coveredBy.includes('copied-regtest-inventory-smoke'));
  assert.ok(balanceRoute.keyReads.directGets.some(key => key.includes('b/')));
  assert.deepEqual(balanceRoute.ordTapExportKeyExpressions, balanceRoute.keyReads);

  const balanceCommand = coverage.websocket.find(command => command.command === 'balance');
  assert.ok(balanceCommand.coveredBy.includes('tap-reader-inventory-parity'));
  assert.ok(balanceCommand.keyReads.directGets.some(key => key.includes('b/')));

  assert.ok(methods.get('getBalance').directGets.some(key => key.includes('b/')));
  assert.ok(methods.get('getLockList').listKeys.some(([length, iterator]) => {
    return length.includes('sl') && iterator.includes('sli');
  }));
});

function missingTapProtocolReferences(coverage, methods) {
  const missing = [];
  for (const route of coverage.rest) {
    for (const method of route.methods) {
      if (!methods.has(method)) missing.push(`REST ${route.route} -> ${method}`);
    }
  }
  for (const command of coverage.websocket) {
    for (const method of command.methods) {
      if (!methods.has(method)) missing.push(`WebSocket ${command.command} -> ${method}`);
    }
  }
  return missing;
}
