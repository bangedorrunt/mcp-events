import type {InboxItem} from '../src/core/index.js';
import {isBatchId, type BatchId} from '../src/delivery-core.js';
import type {Clock} from '../src/delivery.js';

export const event = (n: number, data: Record<string, unknown> = {value: n}): InboxItem => ({
  server: 's', watch: 'w',
  observation: {type: 'event', event: {eventId: `e${n}`, name: 'example.changed', timestamp: '2026-11-26T00:00:00Z', data, cursor: String(n)}},
});

export const status: InboxItem = {server: 's', watch: 'w', observation: {type: 'status', status: 'retrying'}};

export const ids = (items: readonly InboxItem[]) => items.map(({observation}) => observation.type === 'event' ? observation.event.eventId : observation.type);

export function batchIds(): () => BatchId {
  let counter = 0;
  return () => {
    const id = `00000000-0000-4000-8000-${String(++counter).padStart(12, '0')}`;
    if (!isBatchId(id)) throw new Error(`${id} is not a UUID`);
    return id;
  };
}

export const settle = () => new Promise<void>(resolve => setImmediate(resolve));

export class FakeClock implements Clock {
  private time = 0;
  private timers: {at: number; fn: () => void}[] = [];

  now = () => this.time;

  after = (ms: number, fn: () => void) => {
    const timer = {at: this.time + ms, fn};
    this.timers.push(timer);
    return () => { this.timers = this.timers.filter(item => item !== timer); };
  };

  get waiting() { return this.timers.length; }

  async advance(ms: number) {
    const end = this.time + ms;
    for (;;) {
      await settle();
      const due = this.timers.filter(timer => timer.at <= end).sort((a, b) => a.at - b.at)[0];
      if (!due) break;
      this.timers = this.timers.filter(timer => timer !== due);
      this.time = due.at;
      due.fn();
    }
    this.time = end;
    await settle();
  }
}
