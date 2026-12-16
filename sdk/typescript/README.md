# Cordis TypeScript SDK

Use generated service clients and the SDK Context for business calls. Node
programs start with `run` from `@cordis-x/sdk/adapters/process`.

## Protocol metadata ownership

Generated modules keep one local string per distinct protobuf descriptor.
Contracts still carry their full descriptor when serialized. The SDK shares a
decoded file registry for identical descriptors across live interfaces in the
same JavaScript runtime. During first resolution, files resolve imports from
previously processed files and standard types. The SDK merges the results in
bulk without rebuilding a growing registry for every file. Each contract
resolves its own root. The registry
index is weak and does not own services, request values or validation policies.
Portable file sets must be in dependency order and have unique, nonempty
filenames outside `google/protobuf/`. The maximum decoded size is 1 MiB.
Standard data roots come from the direct standard imports of `runtime.proto`.
Other standard imports can satisfy dependencies without becoming data roots.

Generated handlers receive independently editable messages by default. A
read-only server may call `typed.reuseReadonlyInputs(this, RequestSchema)`
and call the returned release function on close. This permits reuse of a
byte-identical prefix in a single-field wrapper with a repeated message
marked `(cordis.schema.shared_list) = true`. Treat the entire input as
immutable. Only byte-free list elements are shared across calls. Binary
fields outside the list remain local and are compared before reusing an
encoding. The per-instance cache retains at most one request up to 1 MiB.
Only contract bindings participate. Checked and audit decode the complete
input. Middleware receives its own editable message.

The same annotation leaves C++ protobuf fields unchanged. In Rust, initialize
marked fields with `items.into()`. Clones share the list until a mutable
borrow detaches it. Use `into_inner()` to recover an owned vector.

Browser embeddings import `serve` and `portConnection` from
`@cordis-x/sdk/adapters/browser`. The embedding supplies an owned MessagePort
carrying complete binary Session frames and establishes the corresponding host
connection. The Session handles the same generated calls, retained scopes,
interface references, cancellation, resource drain and teardown as Node.

An activation Context cannot be saved for later UI events. Retain a Cordis Scope
and enter a new callback for each interaction. DOM nodes and React functions stay
in the client; public generated values cross the transport. Browser embedding
code owns window/origin admission and closes the port on loss. Node-only stdio
and HTTP setup are not included in the browser entry.

Generated clients expose static `contract()` and `interface()` descriptions for
binding declarations. Generated `pb_*` namespaces expose request/response schemas
alongside these clients without requiring an author-maintained service map.

Generated interface clients prepare a deeply frozen `descriptor()` on first
use. Export each implementation with the generated `export(ctx, server)`
method. The first export includes the definition. Once the host confirms a
binding, later exports in that activation reuse it. Objects still have separate
references and close independently. See [the counter example](examples/references.ts).

For a dynamic definition, `typed.prepareInterface(input)` creates an immutable
snapshot. Reuse the returned object for repeated exports and prepare a fresh
snapshot when the definition changes. A mutable input is normalized on each
export. Update the host and SDK together and regenerate the clients when
adopting this protocol.
