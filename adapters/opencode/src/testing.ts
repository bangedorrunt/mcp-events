/** Testable built export for the opencode adapter (e2e drives this bundle).
 *
 * The plugin entry (index.js) is how opencode loads the adapter, but e2e
 * needs WatchManager + marker helpers with a single shared module state, so
 * they must come from ONE bundle. Import only from dist/testing.js in tests;
 * per-module dist/*.js files are stale build leftovers (dist is cleaned on
 * every build, so a stale file can never be loaded).
 */
export { WatchManager, defaultStateDir } from "./manager.js";
export { writeLoadMarker, readLoadMarker } from "./load-marker.js";
export type { LoadMarker } from "./load-marker.js";
