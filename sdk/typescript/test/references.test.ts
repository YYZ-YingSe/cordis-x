import assert from 'node:assert/strict';
import test from 'node:test';
import { CounterClient } from '@cordis-x/example-contracts/references';
import { normalizeInterface, operation, valueInterface } from '../src/core/contract.ts';
import { messageType } from '../src/core/protobuf.ts';
import { ReferenceRegistry } from '../src/adapters/session/references.ts';
import { Refusal, type Value } from '../src/index.ts';

const object = { invoke() { throw Error('unexpected call'); }, close() {} };

test('generated descriptors are deeply immutable, dynamic inputs remain caller-owned', () => {
  const contract = CounterClient.descriptor();
  assert.equal(CounterClient.descriptor(), contract);
  assert.equal(normalizeInterface(contract), contract);
  const method = operation(contract.methods, 'get');
  assert.throws(() => method.errors.push('changed'), TypeError);
  assert.throws(() => { method.args.message = 'bad'; }, TypeError);
  assert.equal(messageType(method.args), messageType(operation(contract.methods, 'same').args));
  const dynamic = valueInterface(false);
  const snapshot = normalizeInterface(dynamic);
  operation(dynamic.methods, 'get').args.message = 'unknown';
  assert.throws(() => normalizeInterface(dynamic), /unknown/);
  assert.equal(operation(snapshot.methods, 'get').args.message, 'google.protobuf.Value');
});

test('only confirmed definitions are reused within the exporting activation', async () => {
  const registry = new ReferenceRegistry(), next = new ReferenceRegistry();
  const descriptor = CounterClient.descriptor();
  const full = { definition: descriptor };
  await assert.rejects(registry.export(descriptor, object, async () => {
    throw new Refusal('denied', 'not accepted');
  }), Refusal);
  assert.ok(registry.released);
  const seen: Value[] = [];
  const publish = async (id: string, selection: Value) => {
    seen.push(selection);
    return { reference: id, binding: 'confirmed' };
  };
  const [first, second] = await Promise.all([
    registry.export(descriptor, object, publish), registry.export(descriptor, object, publish),
  ]);
  const third = await registry.export(descriptor, object, publish);
  const fresh = await next.export(descriptor, object, publish);
  assert.deepEqual(seen, [full, full, { binding: 'confirmed' }, full]);
  assert.equal(new Set([first, second, third]).size, 3);
  const ctx = { async finish() {} } as Parameters<ReferenceRegistry['close']>[1];
  await registry.close(first, ctx);
  assert.ok(!registry.released);
  await registry.close(second, ctx);
  await registry.close(third, ctx);
  await next.close(fresh, ctx);
  assert.ok(registry.released && next.released);
});

test('an export without a metadata reservation does not teach the registry a binding', async () => {
  const registry = new ReferenceRegistry();
  const descriptor = CounterClient.descriptor();
  for (let i = 0; i < 2; i++) {
    await registry.export(descriptor, object, async (id, selection) => {
      assert.deepEqual(selection, { definition: descriptor });
      return { reference: id };
    });
  }
});
