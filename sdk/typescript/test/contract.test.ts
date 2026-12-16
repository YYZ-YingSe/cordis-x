import assert from 'node:assert/strict';
import test from 'node:test';
import { checkValue, compareInterfaces, normalizeInterface, operation, valueInterface } from '../src/core/contract.ts';
import { runtimeSchema } from '#cordis-generated/schema';
import { create, toBinary } from '@bufbuild/protobuf';
import { FileDescriptorSetSchema } from '@bufbuild/protobuf/wkt';
import { encodeBase64 } from '../src/core/encoding.ts';
import { messageType } from '../src/core/protobuf.ts';
import { counterInterface } from '../examples/resources/contract.ts';
test('independent interfaces share only immutable schema metadata', () => {
    const a = operation(normalizeInterface(valueInterface(false)).methods, 'a');
    const b = operation(normalizeInterface(valueInterface(false)).methods, 'b');
    assert.notEqual(a.args, b.args);
    assert.equal(messageType(a.args), messageType(b.args));
    const original = messageType(a.args);
    a.args.message = 'google.protobuf.StringValue';
    assert.equal(messageType(a.args).typeName, a.args.message);
    assert.equal(messageType(b.args), original);
    a.args.descriptor = 'AAAA';
    assert.throws(() => messageType(a.args));
    assert.equal(messageType(b.args), original);
});

test('file registration preserves dependency identity, standard imports and resolution order', () => {
    const base = { name: 'base.proto', package: 'demo', syntax: 'proto3', messageType: [{ name: 'Base' }] };
    const child = { name: 'child.proto', package: 'demo', syntax: 'proto3',
        dependency: [base.name, 'google/protobuf/timestamp.proto'], messageType: [{ name: 'Child' }] };
    const encode = (file: (typeof base | typeof child)[]) =>
        encodeBase64(toBinary(FileDescriptorSetSchema, create(FileDescriptorSetSchema, { file })));
    const descriptor = encode([base, child]);
    const root = messageType({ message: 'demo.Child', descriptor });
    assert.equal(root.file.dependencies[0], messageType({ message: 'demo.Base', descriptor }).file);
    assert.equal(root.file.dependencies[1].proto.name, 'google/protobuf/timestamp.proto');
    assert.throws(() => messageType({ message: 'google.protobuf.Timestamp', descriptor }));
    assert.equal(messageType({ message: 'google.protobuf.Value', descriptor: encode([]) }).typeName, 'google.protobuf.Value');
    assert.throws(() => messageType({ message: 'demo.Child', descriptor: encode([child, base]) }));
    assert.throws(() => messageType({ message: 'demo.Child', descriptor: encode([]) }));
    const replacement = { ...base, messageType: [{ name: 'New' }] };
    for (const file of [base, replacement, { ...base, name: 'google/protobuf/own.proto' }])
        assert.throws(() => messageType({ message: 'demo.Child', descriptor: encode([base, file, child]) }));
    assert.throws(() => messageType({ message: 'cordis.schema.Base', descriptor: encode([{ ...base, package: 'cordis.schema' }]) }));
    assert.throws(() => messageType({ message: 'google.protobuf.Value', descriptor: encode([{ ...base, name: '' }]) }));
    assert.equal(root.file.dependencies[0].messages[0].name, 'Base');
});

test('descriptor budget counts decoded bytes including unknown fields', () => {
    for (const size of [1048575, 1048576, 1048577, 1048578]) {
        const bytes = new Uint8Array(size);
        const length = size - 4;
        bytes.set([18, (length & 127) | 128, ((length >> 7) & 127) | 128, length >> 14]);
        const resolve = () => messageType({ message: 'google.protobuf.Value', descriptor: encodeBase64(bytes) });
        if (size > 1048576) assert.throws(resolve);
        else assert.equal(resolve().typeName, 'google.protobuf.Value');
    }
});

test('structural comparison normalizes sets and locates semantic drift', () => {
    const a = valueInterface(true);
    a.capabilities = ['clock', 'log'];
    const b = structuredClone(a);
    b.capabilities.reverse();
    compareInterfaces(a, b);
    operation(a.methods, 'echo').errors.push('ordinary_only');
    assert.deepEqual(operation(operation(a.resources, 'counter').methods, 'get').errors, ['*']);
    const changed = structuredClone(counterInterface);
    operation(operation(changed.resources, 'counter').methods, 'add').args = { message: 'google.protobuf.StringValue', descriptor: runtimeSchema };
    assert.throws(() => compareInterfaces(counterInterface, changed), /resources.*counter.*add.*args/);
    assert.throws(() => compareInterfaces(counterInterface, valueInterface(true)), /interface/);
});
test('missing, duplicate, unknown and unbounded descriptors fail closed', () => {
    assert.throws(() => normalizeInterface(undefined));
    assert.throws(() => normalizeInterface({ ...counterInterface, legacy: true }));
    assert.throws(() => normalizeInterface({ ...counterInterface, capabilities: ['clock', 'clock'] }), /duplicate/);
    assert.throws(() => normalizeInterface({ ...counterInterface, capabilities: Array.from({ length: 4097 }, (_, i) => `c${i}`) }), /limit/);
    const invalid = structuredClone(counterInterface) as any;
    invalid.resources.value.counter.release = 'never';
    assert.throws(() => normalizeInterface(invalid), /lifecycle/);
    assert.throws(() => operation(counterInterface.methods, 'undeclared'), /undeclared/);
});
test('message contracts use the standard protobuf parser', () => {
    const integer = { message: 'google.protobuf.Int64Value', descriptor: runtimeSchema };
    checkValue(integer, '9223372036854775807', 'args');
    assert.throws(() => checkValue(integer, '9223372036854775808', 'args'));
    assert.throws(() => checkValue(integer, 1.5, 'args'));
    assert.throws(() => checkValue({ ...integer, message: 'missing.Type' }, 1, 'args'));
});
