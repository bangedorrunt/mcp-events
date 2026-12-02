import {openStateStore} from '../../dist/index.js';
const [stateDir, owner] = process.argv.slice(2);
const store = openStateStore({storeDir: stateDir, adapter: 'agy'});
await store.initialize();
const items = await store.claimPending({owner, max: 10, ceilingMs: 30_000});
process.stdout.write(JSON.stringify(items.map(i => i.id)) + '\n');
// hold until parent closes stdin so pid stays alive
await new Promise(resolve => { process.stdin.resume(); process.stdin.on('end', resolve); process.stdin.on('close', resolve); });
