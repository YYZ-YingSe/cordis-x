import { create } from '@bufbuild/protobuf';
import { CounterClient, DirectoryExport, type CounterServer } from '@cordis-x/example-contracts/references';
import { Int64Schema, UnitSchema } from '@cordis-x/example-contracts/references/messages/cordis/types';
import { run } from '../src/adapters/process.ts';

await run(DirectoryExport(() => ({
  async get(ctx) {
    let count = 0n;
    const server: CounterServer = {
      async add(_, args) { count += args.value!; return create(Int64Schema, { value: count }); },
      async get() { return create(Int64Schema, { value: count }); },
      async same() { return counter; },
      async close() {},
    };
    const counter = await CounterClient.export(ctx, server);
    return counter;
  },
  async put() { return create(UnitSchema); },
  async nested(_, args) { return args; },
}), {}), { http: !process.argv.includes('--stdio-only') });
