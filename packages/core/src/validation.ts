/*
 * Ported from pi-mcp-events/opencode-mcp-events core validation (stronger schema guards).
 * Copyright (c) 2026 Sanity AS / opencode-mcp-events contributors
 * SPDX-License-Identifier: MIT
 */
import {argumentHeaderDeclarations, argumentHeaders, type ArgumentHeader} from './argument-headers.js';
import {Ajv as AjvDraft7, type ValidateFunction} from 'ajv';
import {Ajv2020} from 'ajv/dist/2020.js';
import {Ajv2019} from 'ajv/dist/2019.js';
import {default as formatsModule} from 'ajv-formats';
import type {EventDescriptor, EventOccurrence} from './protocol.js';

const addFormats = (formatsModule as any).default ?? formatsModule;
const maxSchemaDepth = 128;
const maxSchemaNodes = 10_000;
const maxSchemaBytes = 1024 * 1024;
const instanceData = new Set(['const', 'default', 'enum', 'example', 'examples']);
const schemaMapKeywords = new Set(['$defs', 'definitions', 'properties', 'patternProperties', 'dependentSchemas', 'dependencies']);
const referenceKeywords = new Set(['$ref', '$dynamicRef', '$recursiveRef']);
const object = (value: unknown): value is Record<string, unknown> => typeof value === 'object' && value !== null && !Array.isArray(value);

function validateSchema(schema: EventDescriptor['inputSchema']) {
  let serialized: string | undefined;
  try { serialized = JSON.stringify(schema); }
  catch (error) { throw new Error('Event JSON Schema must be JSON serializable', {cause: error}); }
  if (serialized === undefined) throw new Error('Event JSON Schema must be JSON serializable');
  if (Buffer.byteLength(serialized) > maxSchemaBytes) throw new Error(`Event JSON Schema exceeds the maximum size (${maxSchemaBytes} bytes)`);

  const pending: Array<{value: unknown; depth: number; schemaMap: boolean}> = [{value: schema, depth: 0, schemaMap: false}];
  let nodes = 0;
  while (pending.length) {
    const current = pending.pop()!;
    const value = current.value;
    if (!object(value) && !Array.isArray(value)) continue;
    if (current.depth > maxSchemaDepth) throw new Error(`Event JSON Schema exceeds the maximum depth (${maxSchemaDepth})`);
    if (++nodes > maxSchemaNodes) throw new Error(`Event JSON Schema exceeds the maximum node count (${maxSchemaNodes})`);
    const schemaMap = current.schemaMap && object(value);
    if (object(value) && !schemaMap) {
      if ((value as any).$async === true) throw new Error('Asynchronous event JSON Schemas are not supported');
      for (const keyword of referenceKeywords) {
        const reference = (value as any)[keyword];
        if (typeof reference === 'string' && !reference.startsWith('#')) {
          throw new Error(`External event JSON Schema references are not supported: ${keyword}`);
        }
      }
    }
    for (const [key, child] of Object.entries(value as any)) {
      if (object(value) && !schemaMap && instanceData.has(key)) continue;
      pending.push({value: child, depth: current.depth + 1, schemaMap: object(value) && !schemaMap && schemaMapKeywords.has(key)});
    }
  }
}

function compile(schema: EventDescriptor['inputSchema']): ValidateFunction {
  validateSchema(schema);
  const options = {strict: false, allErrors: false, validateFormats: true, addUsedSchema: false};
  const dialect = typeof schema === 'boolean' ? undefined : (schema as any).$schema;
  let ajv: Ajv2020 | Ajv2019 | AjvDraft7;
  if (dialect === 'http://json-schema.org/draft-07/schema#') ajv = new AjvDraft7(options);
  else if (dialect === 'https://json-schema.org/draft/2019-09/schema') ajv = new Ajv2019(options);
  else if (dialect === undefined || dialect === 'https://json-schema.org/draft/2020-12/schema') ajv = new Ajv2020(options);
  else throw new Error('Unsupported event JSON Schema dialect');
  addFormats(ajv);
  return ajv.compile(schema as any);
}

export class EventContract {
  readonly descriptor: EventDescriptor;
  private readonly headers: ArgumentHeader[];
  private readonly input: ValidateFunction;
  private readonly payload: ValidateFunction;
  constructor(descriptor: EventDescriptor, httpHeaders = false) {
    this.descriptor = descriptor;
    this.input = compile(descriptor.inputSchema);
    this.payload = compile(descriptor.payloadSchema);
    this.headers = httpHeaders ? argumentHeaderDeclarations(descriptor.inputSchema) : [];
  }
  arguments(value: Record<string, unknown>) {
    if (!this.input(value)) throw new Error('Subscription arguments do not match inputSchema');
    this.argumentHeaders(value);
  }
  argumentHeaders(value: unknown) { return argumentHeaders(this.headers, value); }
  event(value: EventOccurrence) {
    if (value.name !== this.descriptor.name) throw new Error('Event name does not match the subscription');
    if (!this.payload(value.data)) throw new Error('Event data does not match payloadSchema');
  }
}
