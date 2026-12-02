// Layout probe for the install gate (plugin-pins check): re-exports the real
// session-dir resolver and SessionState so the gate can boot the built
// adapter against a temp mcp-events.json and assert the unified layout.
// Side-effect free: importing this module starts no server.
export {resolveSessionStateDir} from './state-dir.js';
export {SessionState} from './core/index.js';
