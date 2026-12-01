export type HttpEventsFixture = {
  start(): Promise<{url: string; port: number}>;
  emit(channel: string, value: number, extra?: {timestamp?: string; note?: string}): Record<string, unknown>;
  close(): Promise<void>;
};

export function createHttpEventsFixture(): HttpEventsFixture;
