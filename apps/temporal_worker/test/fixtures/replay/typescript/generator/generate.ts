import { Worker } from '@temporalio/worker';
import { Client, Connection } from '@temporalio/client';
import * as fs from 'fs';
import * as path from 'path';
import * as activities from './activities';

const ADDRESS = process.env.TEMPORAL_ADDRESS || '127.0.0.1:7233';
const TASK_QUEUE = 'ts-fixtures';
const OUT = process.env.FIXTURE_DIR || path.join(__dirname, '..', 'out');

async function main() {
  fs.mkdirSync(OUT, { recursive: true });

  const connection = await Connection.connect({ address: ADDRESS });
  const client = new Client({ connection });

  const worker = await Worker.create({
    connection: await (await import('@temporalio/worker')).NativeConnection.connect({ address: ADDRESS }),
    taskQueue: TASK_QUEUE,
    workflowsPath: require.resolve('./workflows'),
    activities,
  });

  const runner = worker.run();

  const cases: Array<{ name: string; workflow: string; args: any[]; after?: (handle: any) => Promise<void> }> = [
    { name: 'activity', workflow: 'activityWorkflow', args: ['hello'] },
    { name: 'two_activities', workflow: 'twoActivityWorkflow', args: ['hello'] },
    { name: 'timer', workflow: 'timerWorkflow', args: [] },
    { name: 'retry', workflow: 'retryWorkflow', args: ['flaky'] },
    {
      name: 'signal_query',
      workflow: 'signalQueryWorkflow',
      args: [],
      after: async (handle) => {
        await handle.signal('finish', 'done');
      },
    },
    {
      name: 'payloads',
      workflow: 'payloadWorkflow',
      args: [
        {
          string: 'text',
          number: 42,
          float: 1.5,
          bool: true,
          null: null,
          list: [1, 'two', false],
          nested: { a: { b: 'c' } },
        },
      ],
    },
  ];

  for (const testCase of cases) {
    const workflowId = `ts-${testCase.name}-${Date.now()}`;
    const handle = await client.workflow.start(testCase.workflow, {
      taskQueue: TASK_QUEUE,
      workflowId,
      args: testCase.args,
    });

    if (testCase.after) {
      await new Promise((resolve) => setTimeout(resolve, 300));
      await testCase.after(handle);
    }

    const result = await handle.result();
    const history = await handle.fetchHistory();

    const proto = await import('@temporalio/proto');
    const HistoryType = proto.temporal.api.history.v1.History;

    // Re-encode through protobufjs so the fixture is exactly what the wire carries. `toJSON`
    // yields proto3 JSON with camelCase names and base64 bytes, which is what the Elixir
    // `Protobuf.JSON` decoder expects.
    const message = HistoryType.fromObject(JSON.parse(JSON.stringify(history)));
    const binary = HistoryType.encode(message).finish();
    const encoded = HistoryType.decode(binary).toJSON();

    fs.writeFileSync(path.join(OUT, `${testCase.name}.bin`), Buffer.from(binary));
    fs.writeFileSync(path.join(OUT, `${testCase.name}.json`), JSON.stringify(encoded, null, 2));
    fs.writeFileSync(
      path.join(OUT, `${testCase.name}.result.json`),
      JSON.stringify({ workflowId, result }, null, 2)
    );
    console.log(`wrote ${testCase.name} (${history.events.length} events) -> ${JSON.stringify(result)}`);
  }

  worker.shutdown();
  await runner;
  await connection.close();
}

main().then(
  () => process.exit(0),
  (error) => {
    console.error(error);
    process.exit(1);
  }
);
