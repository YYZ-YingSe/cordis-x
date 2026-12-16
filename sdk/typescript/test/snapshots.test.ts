import test from 'node:test';
import assert from 'node:assert/strict';
import { create, fromBinary, toBinary } from '@bufbuild/protobuf';
import { EventSchema, EventCheckSchema, type Event } from '@cordis-x/test-contracts/profile/messages/profile';
import { protobuf, reuseReadonlyInputs } from '../src/core/typed.ts';

const codec = protobuf(EventSchema);
const batch = (...names: string[]) => toBinary(EventSchema, create(EventSchema, {
    body: { case: 'batch', value: { values: names.map(name => ({ id: 1n, name })) } },
}));
function items(event: Event) {
    if (event.body.case !== 'batch') throw Error('missing batch');
    return event.body.value.values;
}

test('shared lists retain exact prefixes only for the opted-in reader', () => {
    const server = {};
    const release = reuseReadonlyInputs(server, EventSchema);
    const read = (bytes: Uint8Array) => codec.decode(bytes, 'contract', server);
    const original = batch('one');
    const first = items(read(original))[0];
    original.fill(0);
    const next = batch('one', 'two');
    const current = read(next);
    assert.equal(items(current)[0], first);
    assert.deepEqual(current, fromBinary(EventSchema, next));
    assert.throws(() => { first.name = 'other'; }, TypeError);
    const check = create(EventCheckSchema, { id: '1', event: current });
    const encoded = protobuf(EventCheckSchema).encode(check);
    assert.deepEqual(encoded, toBinary(EventCheckSchema, check));
    encoded.fill(0);
    check.id = '2';
    assert.deepEqual(protobuf(EventCheckSchema).encode(check), toBinary(EventCheckSchema, check));
    assert.equal(items(read(batch('new', 'two')))[0].name, 'new');
    assert.deepEqual(read(batch()), fromBinary(EventSchema, batch()));
    for (const copy of [codec.decode(next), codec.decode(next, 'contract', {}),
        codec.decode(next, 'checked', server), codec.decode(next, 'audit', server)]) {
        items(copy)[0].name = 'edited';
    }
    release();
    items(read(next))[0].name = 'edited';
    assert.equal(first.name, 'one');
});

test('binary metadata stays local, preserves the frame type and invalidates its encoding on edit', () => {
    const owner = {};
    reuseReadonlyInputs(owner, EventSchema);
    // A length-delimited unknown field models opaque binary metadata alongside the list.
    const frame = (name: string) => Buffer.from([82, 2, 1, 2, ...batch(name)]);
    const initial = frame('first');
    const first = codec.decode(initial, 'contract', owner);
    const second = frame('first');
    const current = codec.decode(second, 'contract', owner);
    assert.equal(items(current)[0], items(first)[0]);
    assert.deepEqual(current, fromBinary(EventSchema, second));
    const check = create(EventCheckSchema, { id: 'x', event: current });
    const send = () => fromBinary(EventCheckSchema, protobuf(EventCheckSchema).encode(check)).event!;
    assert.equal(send().$unknown![0].data.at(-1), 2);
    current.$unknown![0].data[2] = 9;
    assert.equal(send().$unknown![0].data.at(-1), 9);
    assert.equal(first.$unknown![0].data.at(-1), 2);
    assert.deepEqual(second, frame('first'));
});

test('standard decoder owns oneof replacement, repeated singular tags and malformed suffixes', () => {
    const owner = {};
    reuseReadonlyInputs(owner, EventSchema);
    const read = (bytes: Uint8Array) => codec.decode(bytes, 'contract', owner);
    const old = batch('one');
    read(old);
    const removed = toBinary(EventSchema, create(EventSchema, { body: { case: 'removed', value: 1n } }));
    for (const bytes of [removed, Uint8Array.of(...old, ...removed, ...old), Uint8Array.of(...old, ...old)]) {
        assert.deepEqual(read(bytes), fromBinary(EventSchema, bytes));
    }
    const broken = Uint8Array.of(...old, 10);
    broken[1]++;
    assert.throws(() => read(broken));
    assert.deepEqual(read(old), fromBinary(EventSchema, old));
});
