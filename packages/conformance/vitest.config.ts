import {resolve, dirname} from 'node:path';
import {fileURLToPath} from 'node:url';
import {defineConfig} from 'vitest/config';

const __dirname = dirname(fileURLToPath(import.meta.url));

export default defineConfig({
  resolve: {
    alias: {
      '@mcp-events/core': resolve(__dirname, '../core/src/index.ts'),
    },
  },
  test: {
    include: ['test/**/*.test.ts'],
  },
});
