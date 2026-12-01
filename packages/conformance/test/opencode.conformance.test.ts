import {recordDelivery} from '@mcp-events/core';
import {defineConformance} from '../src/index.js';

defineConformance({
  adapter: 'opencode',
  recordDelivery,
});
