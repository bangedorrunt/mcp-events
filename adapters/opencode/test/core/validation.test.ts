import {Ajv2020} from 'ajv/dist/2020.js';
import {afterEach, describe, expect, it, vi} from 'vitest';
import {EventContract} from '../../src/core/validation.ts';
import type {EventDescriptor} from '../../src/core/protocol.ts';

const descriptor: EventDescriptor = {
  name: 'example.changed', delivery: ['poll'], inputSchema: true, payloadSchema: true,
};
const event = (data: Record<string, unknown>) => ({
  eventId: 'e', name: descriptor.name, timestamp: '2026-10-29T12:00:00Z', cursor: null, data,
});

afterEach(() => { vi.restoreAllMocks(); });

describe('event JSON Schema safety', () => {
  it.each([
    {$async: true, type: 'object'},
    {$defs: {deferred: {$async: true, type: 'object'}}, $ref: '#/$defs/deferred'},
    {$defs: {unused: {$async: true, type: 'object'}}, type: 'object'},
    {type: 'object', properties: {nested: {allOf: [{$async: true}]}}},
  ])('rejects $async before AJV compilation, including referenced schemas: %j', schema => {
    const compile = vi.spyOn(Ajv2020.prototype, 'compile');
    expect(() => new EventContract({...descriptor, inputSchema: schema, payloadSchema: schema})).toThrow(/async/i);
    expect(compile).not.toHaveBeenCalled();
  });

  it.each([
    'https://example.com/private-schema.json',
    'other-schema.json#/$defs/value',
    {$dynamicRef: 'https://example.com/dynamic-schema'},
    {$recursiveRef: 'https://example.com/recursive-schema'},
  ])('rejects external references before AJV compilation without fetching: %j', reference => {
    const fetch = vi.spyOn(globalThis, 'fetch');
    const compile = vi.spyOn(Ajv2020.prototype, 'compile');
    const schema = typeof reference === 'string' ? {$ref: reference} : reference;
    expect(() => new EventContract({...descriptor, inputSchema: schema, payloadSchema: schema})).toThrow(/external/i);
    expect(compile).not.toHaveBeenCalled();
    expect(fetch).not.toHaveBeenCalled();
  });

  it.each([
    {type: 'object', properties: {const: {$async: true}}},
    {type: 'object', properties: {default: {$async: true}}},
    {type: 'object', properties: {enum: {$async: true}}},
    {type: 'object', properties: {examples: {$async: true}}},
    {$defs: {const: {$async: true}}, $ref: '#/$defs/const'},
    {$defs: {const: {$ref: 'https://example.com/private-schema.json'}}, $ref: '#/$defs/const'},
  ])('checks subschemas whose names match instance-data keywords: %j', schema => {
    const compile = vi.spyOn(Ajv2020.prototype, 'compile');
    expect(() => new EventContract({...descriptor, inputSchema: schema, payloadSchema: schema})).toThrow(/async|external/i);
    expect(compile).not.toHaveBeenCalled();
  });

  it.each([
    {const: {$async: true, $ref: 'https://example.com/instance-data'}},
    {default: {$async: true, $ref: 'https://example.com/instance-data'}},
    {enum: [{$async: true, $ref: 'https://example.com/instance-data'}]},
    {examples: [{$async: true, $ref: 'https://example.com/instance-data'}]},
    {type: 'object', properties: {value: {const: {$async: true, $ref: 'https://example.com/instance-data'}}}},
  ])('does not treat instance data as schemas: %j', schema => {
    expect(() => new EventContract({...descriptor, inputSchema: schema, payloadSchema: true})).not.toThrow();
  });

  it('supports local references and registered formats', () => {
    const schema = {
      $defs: {payload: {type: 'object', required: ['email'], properties: {email: {type: 'string', format: 'email'}}}},
      $ref: '#/$defs/payload',
    };
    const contract = new EventContract({...descriptor, payloadSchema: schema});
    expect(() => contract.event(event({email: 'dev@example.com'}))).not.toThrow();
    expect(() => contract.event(event({email: 'not-an-email'}))).toThrow('payloadSchema');
  });

  it('bounds schema depth before AJV compilation', () => {
    const compile = vi.spyOn(Ajv2020.prototype, 'compile');
    let schema: Record<string, unknown> = {type: 'object'};
    for (let depth = 0; depth < 129; depth++) schema = {allOf: [schema]};
    expect(() => new EventContract({...descriptor, inputSchema: schema, payloadSchema: schema})).toThrow(/depth/i);
    expect(compile).not.toHaveBeenCalled();
  });

  it('bounds schema node count before AJV compilation', () => {
    const compile = vi.spyOn(Ajv2020.prototype, 'compile');
    const definitions = Object.fromEntries(Array.from({length: 10_001}, (_, index) => [`schema${index}`, {type: 'null'}]));
    const schema = {$defs: definitions};
    expect(() => new EventContract({...descriptor, inputSchema: schema, payloadSchema: schema})).toThrow(/node count/i);
    expect(compile).not.toHaveBeenCalled();
  });

  it('bounds serialized schema size before AJV compilation', () => {
    const compile = vi.spyOn(Ajv2020.prototype, 'compile');
    const schema = {type: 'object', description: 'x'.repeat(1024 * 1024 + 1)};
    expect(() => new EventContract({...descriptor, inputSchema: schema, payloadSchema: schema})).toThrow(/size|bytes/i);
    expect(compile).not.toHaveBeenCalled();
  });

  it.each([
    'http://json-schema.org/draft-07/schema#',
    'https://json-schema.org/draft/2019-09/schema',
    'https://json-schema.org/draft/2020-12/schema',
  ])('keeps dialect and format validation for %s', dialect => {
    const contract = new EventContract({...descriptor, payloadSchema: {
      $schema: dialect, type: 'object', required: ['email'], properties: {email: {type: 'string', format: 'email'}},
    }});
    expect(() => contract.event(event({email: 'dev@example.com'}))).not.toThrow();
    expect(() => contract.event(event({email: 'invalid'}))).toThrow('payloadSchema');
  });
});
