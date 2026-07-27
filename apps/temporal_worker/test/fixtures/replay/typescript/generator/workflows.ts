import * as wf from '@temporalio/workflow';
import type * as activities from './activities';

const { echo, sum, failTwice } = wf.proxyActivities<typeof activities>({
  startToCloseTimeout: '1 minute',
});

/** One Activity, one result. */
export async function activityWorkflow(value: string): Promise<string> {
  return await echo(value);
}

/** Two Activities in sequence, exercising command ordering across Workflow Tasks. */
export async function twoActivityWorkflow(value: string): Promise<string> {
  const first = await echo(value);
  const total = await sum(2, 3);
  return `${first}:${total}`;
}

/** A durable timer, forcing a second Workflow Task. */
export async function timerWorkflow(): Promise<string> {
  await wf.sleep('10 milliseconds');
  return 'slept';
}

/** An Activity retried by the server until it succeeds. */
export async function retryWorkflow(marker: string): Promise<string> {
  return await failTwice(marker);
}

/** A Signal and a Query, then completion. */
export const finishSignal = wf.defineSignal<[string]>('finish');
export const stateQuery = wf.defineQuery<string>('state');

export async function signalQueryWorkflow(): Promise<string> {
  let state = 'waiting';
  wf.setHandler(finishSignal, (value: string) => {
    state = value;
  });
  wf.setHandler(stateQuery, () => state);
  await wf.condition(() => state !== 'waiting');
  return state;
}

/** Structured payloads, to pin JSON conversion across SDKs. */
export async function payloadWorkflow(input: unknown): Promise<unknown> {
  return input;
}
