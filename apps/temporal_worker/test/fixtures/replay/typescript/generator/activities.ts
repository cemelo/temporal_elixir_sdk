export async function echo(value: string): Promise<string> {
  return value.toUpperCase();
}

export async function sum(a: number, b: number): Promise<number> {
  return a + b;
}

export async function failTwice(marker: string): Promise<string> {
  // Activity retries are driven by the server; the attempt number comes from the Activity context.
  const { Context } = require('@temporalio/activity');
  const attempt = Context.current().info.attempt;
  if (attempt < 3) {
    throw new Error(`${marker} attempt ${attempt}`);
  }
  return `${marker}:${attempt}`;
}
