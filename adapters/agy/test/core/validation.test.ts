import {describe, expect, it} from 'vitest';
import {
  argumentHeaderDeclarations,
  argumentHeaders,
  decodeHeaderValue,
  encodeHeaderValue,
  EventContract,
  InvalidHeaderAnnotation,
  type EventDescriptor,
} from '../../src/core/index.js';

function descriptor(inputSchema: EventDescriptor['inputSchema'], payloadSchema: EventDescriptor['payloadSchema'] = true): EventDescriptor {
  return {name: 'example.changed', delivery: ['poll', 'push'], inputSchema, payloadSchema};
}

describe('EventContract JSON Schema validation and DoS guards', () => {
  it('supports Draft-07, Draft 2019-09, Draft 2020-12, boolean schemas, and ajv-formats', () => {
    for (const dialect of [
      undefined,
      'http://json-schema.org/draft-07/schema#',
      'https://json-schema.org/draft/2019-09/schema',
      'https://json-schema.org/draft/2020-12/schema',
    ]) {
      const schema = {
        ...(dialect === undefined ? {} : {$schema: dialect}),
        type: 'object',
        properties: {email: {type: 'string', format: 'email'}},
        required: ['email'],
      };
      const contract = new EventContract(descriptor(schema, schema));
      expect(() => contract.arguments({email: 'ops@example.com'})).not.toThrow();
      expect(() => contract.arguments({email: 'not-an-email'})).toThrow();
      expect(() => contract.event({
        eventId: '1', name: 'example.changed', timestamp: '2026-10-25T12:00:00Z', cursor: 'c1',
        data: {email: 'ops@example.com'},
      })).not.toThrow();
      expect(() => contract.event({
        eventId: '2', name: 'example.changed', timestamp: '2026-10-25T12:00:00Z', cursor: 'c2',
        data: {email: 'bad'},
      })).toThrow();
    }

    const allowAll = new EventContract(descriptor(true, true));
    expect(() => allowAll.arguments({any: 1})).not.toThrow();
    const denyAll = new EventContract(descriptor(false, false));
    expect(() => denyAll.arguments({})).toThrow();
    expect(() => new EventContract(descriptor({$schema: 'https://example.invalid/custom-draft'}))).toThrow('Unsupported event JSON Schema dialect');
  });

  it('rejects oversized, overly deep, high-node, $async, and external $ref schemas', () => {
    const oversized = {type: 'object', description: 'x'.repeat(1024 * 1024 + 16)};
    expect(() => new EventContract(descriptor(oversized))).toThrow('maximum size');

    let deep: Record<string, unknown> = {type: 'string'};
    for (let i = 0; i < 130; i++) deep = {properties: {nested: deep}};
    expect(() => new EventContract(descriptor(deep))).toThrow('maximum depth');

    const manyProps: Record<string, unknown> = {};
    for (let i = 0; i < 10_005; i++) manyProps[`k${i}`] = {type: 'string'};
    expect(() => new EventContract(descriptor({type: 'object', properties: manyProps}))).toThrow('maximum node count');

    expect(() => new EventContract(descriptor({$async: true, type: 'object'}))).toThrow('Asynchronous');

    for (const keyword of ['$ref', '$dynamicRef', '$recursiveRef']) {
      expect(() => new EventContract(descriptor({[keyword]: 'https://evil.example/schema.json'}))).toThrow('External');
    }

    const localRef = new EventContract(descriptor({
      $defs: {id: {type: 'string'}},
      type: 'object',
      properties: {station: {$ref: '#/$defs/id'}},
      required: ['station'],
    }));
    expect(() => localRef.arguments({station: 'harbor'})).not.toThrow();
    expect(() => localRef.arguments({station: 123})).toThrow();

    const instanceDataAllowed = new EventContract(descriptor({
      type: 'object',
      properties: {
        meta: {
          type: 'object',
          default: {$ref: 'https://example.com/data', $async: true},
          examples: [{$ref: 'file:///etc/passwd'}],
        },
      },
    }));
    expect(() => instanceDataAllowed.arguments({})).not.toThrow();
  });
});

describe('Streamable HTTP routing headers (x-mcp-header and base64 sentinel)', () => {
  it('encodes and decodes plain ASCII, non-ASCII, padded, empty, and sentinel-colliding header values', () => {
    expect(encodeHeaderValue('weather.alert')).toBe('weather.alert');
    expect(decodeHeaderValue('weather.alert')).toBe('weather.alert');

    for (const special of ['', ' leading', 'trailing ', 'café', '=?base64?YWJj?=']) {
      const encoded = encodeHeaderValue(special);
      expect(encoded.startsWith('=?base64?')).toBe(true);
      expect(encoded.endsWith('?=')).toBe(true);
      expect(decodeHeaderValue(encoded)).toBe(special);
    }
    expect(decodeHeaderValue('=?base64?not_valid_base64!?=')).toBeUndefined();
  });

  it('extracts valid x-mcp-header annotations and rejects invalid or unreachable ones', () => {
    const declarations = argumentHeaderDeclarations({
      type: 'object',
      properties: {
        station: {type: 'string', 'x-mcp-header': 'Station'},
        nested: {
          type: 'object',
          properties: {
            limit: {type: 'integer', 'x-mcp-header': 'Limit'},
            verbose: {type: 'boolean', 'x-mcp-header': 'Verbose'},
          },
        },
      },
    });
    expect(argumentHeaders(declarations, {station: 'harbor café', nested: {limit: 5, verbose: true}})).toEqual({
      'Mcp-Param-Station': encodeHeaderValue('harbor café'),
      'Mcp-Param-Limit': '5',
      'Mcp-Param-Verbose': 'true',
    });

    expect(() => argumentHeaders(declarations, {nested: {limit: Number.MAX_SAFE_INTEGER + 1}})).toThrow();
    expect(() => argumentHeaderDeclarations({type: 'object', 'x-mcp-header': 'Root'})).toThrow(InvalidHeaderAnnotation);
    expect(() => argumentHeaderDeclarations({
      type: 'object',
      properties: {a: {type: 'string', 'x-mcp-header': 'Dup'}, b: {type: 'string', 'x-mcp-header': 'dup'}},
    })).toThrow(InvalidHeaderAnnotation);
    expect(() => argumentHeaderDeclarations({
      type: 'object',
      oneOf: [{properties: {a: {type: 'string', 'x-mcp-header': 'Unreachable'}}}],
    })).toThrow(InvalidHeaderAnnotation);
  });
});
