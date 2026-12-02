import {openStateStore} from '../../dist/index.js';

const [stateDir, label] = process.argv.slice(2);
if (!stateDir) { console.error('missing stateDir'); process.exit(2); }
const store = openStateStore({storeDir: stateDir, adapter: 'agy'});
await store.initialize();
const r = await store.storeBeforeAck({
  watchKey: 'w1',
  seenEventId: 'e1',
  cursor: 'c1',
  observation: {type: 'event', event: {eventId: 'e1', name: 'n', timestamp: '2026-01-01T00:00:00Z', data: {label}}},
});
process.stdout.write(JSON.stringify(r));
