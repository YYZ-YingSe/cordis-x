import { fromBinary, toBinary, type DescField, type DescMessage, type Message } from '@bufbuild/protobuf';
import { BinaryReader, BinaryWriter, WireType } from '@bufbuild/protobuf/wire';

// One bounded snapshot per explicitly read-only receiver. Never key on a
// session id, cursor, hash, type name or presumed append-only behaviour.
type Prefix = { wire: Uint8Array; items: readonly Message[] };
type Plan = { schema: DescMessage; path: DescField[]; list?: DescField; previous?: Prefix };
const readers = new WeakMap<object, Plan>();
const encoded = new WeakMap<Message, { schema: DescMessage; wire: Uint8Array }>();
const maxBytes = 1024 * 1024;

export function registerReader(owner: object, schema: DescMessage, marked: (f: DescField) => boolean) {
    const plan: Plan = { schema, path: [] };
    const seen = new Set<DescMessage>();
    function find(desc: DescMessage): boolean {
        if (seen.has(desc) || plan.path.length > 64) return false;
        seen.add(desc);
        const field = desc.fields[0];
        if (desc.fields.length === 1 && field.fieldKind === 'list' && field.message && marked(field)) {
            plan.list = field;
            return true;
        }
        for (const f of desc.fields) {
            if (f.fieldKind !== 'message') continue;
            plan.path.push(f);
            if (find(f.message)) return true;
            plan.path.pop();
        }
        return false;
    }
    find(schema);
    readers.set(owner, plan);
    return () => { if (readers.get(owner) === plan) readers.delete(owner); };
}

type Segment = { bytes: Uint8Array; start: number; end: number; field: DescField };
// Leave protobuf merge/oneof semantics entirely to the standard decoder
// whenever a path is ambiguous. Only complete, already decoded lists qualify.
function locate(bytes: Uint8Array, path: DescField[]) {
    const parents: Segment[] = [];
    for (const field of path) {
        const reader = new BinaryReader(bytes);
        let child: Uint8Array | undefined;
        while (reader.pos < reader.len) {
            const start = reader.pos;
            const [num, wire] = reader.tag();
            if (num === field.number) {
                if (child || wire !== WireType.LengthDelimited) return;
                child = reader.bytes();
                parents.push({ bytes, start, end: reader.pos, field });
            } else {
                if (field.oneof?.fields.some(f => f.number === num)) return;
                reader.skip(wire, num, 100);
            }
        }
        if (!child) return;
        bytes = child;
    }
    return { bytes, parents };
}

function appendOnly(bytes: Uint8Array, prior: Uint8Array) {
    if (prior.length > bytes.length) return false;
    for (let i = 0; i < prior.length; ++i) if (prior[i] !== bytes[i]) return false;
    return true;
}

function suffix(bytes: Uint8Array, parents: Segment[]) {
    for (let i = parents.length - 1; i >= 0; --i) {
        const { bytes: parent, start, end, field } = parents[i];
        bytes = new BinaryWriter().raw(parent.subarray(0, start)).tag(field.number, WireType.LengthDelimited)
            .bytes(bytes).raw(parent.subarray(end)).finish();
    }
    return bytes;
}

// Decoded bytes (also unknown fields) can alias mutable transport storage.
// Never publish those graphs as immutable or reuse their encoding.
function immutable(value: unknown, budget: { left: number }): boolean {
    if (value === null || typeof value !== 'object') return true;
    if (ArrayBuffer.isView(value) || --budget.left < 0) return false;
    if (Object.isFrozen(value)) return true;
    for (const child of Object.values(value)) if (!immutable(child, budget)) return false;
    Object.freeze(value);
    return true;
}

export function readSnapshot(owner: object, schema: DescMessage, wire: Uint8Array): Message | undefined {
    const plan = readers.get(owner);
    if (!plan || plan.schema !== schema || !plan.list || wire.length > maxBytes) return;
    const part = locate(wire, plan.path);
    if (!part) return;
    const prior = plan.previous;
    const reuse = prior && appendOnly(part.bytes, prior.wire);
    const bytes = reuse ? suffix(part.bytes.subarray(prior.wire.length), part.parents) : wire;
    const value = fromBinary(schema, bytes, { recursionLimit: 100 });
    let holder: any = value;
    for (const f of plan.path) holder = f.oneof ? holder[f.oneof.localName].value : holder[f.localName];
    const key = plan.list.localName;
    if (reuse) holder[key] = prior.items.concat(holder[key]);
    const budget = { left: 65536 };
    plan.previous = undefined;
    if (holder[key].length <= 4096 && immutable(holder, budget)) {
        // Copy rather than retaining a subarray of the transport frame.
        const copy = Uint8Array.from(wire);
        const offset = part.bytes.byteOffset - wire.byteOffset;
        plan.previous = { wire: copy.subarray(offset, offset + part.bytes.length), items: holder[key] };
        if (immutable(value, budget)) encoded.set(value, { schema, wire: copy });
    }
    return value;
}

// A hook envelope can carry the exact original request while its own
// metadata is encoded afresh. Never return the retained buffer to a caller.
export function encodeSnapshot(schema: DescMessage, value: Message): Uint8Array | undefined {
    const field = schema.fields.at(-1);
    if (field?.fieldKind !== 'message' || field.oneof) return;
    const child = (value as any)[field.localName];
    const cached = child && encoded.get(child);
    if (!cached || cached.schema !== field.message || value.$unknown?.length) return;
    const header = toBinary(schema, { ...value, [field.localName]: undefined });
    return new BinaryWriter().raw(header).tag(field.number, WireType.LengthDelimited).bytes(cached.wire).finish();
}
