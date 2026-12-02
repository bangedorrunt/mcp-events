export interface EventsServerFixture {
  url: string;
  polls: Array<Record<string, unknown>>;
  close: () => Promise<void>;
}
export function startEventsServer(): Promise<EventsServerFixture>;
