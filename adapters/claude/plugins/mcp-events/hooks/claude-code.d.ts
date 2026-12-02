/**
 * Host-provided Claude Code APIs. No npm types exist for these; the shapes
 * below cover exactly what the hooks and their tests use. Keep loose and
 * truthful rather than strict and wrong.
 */
declare module 'claude-code' {
  export interface McpConnectResult {
    isConnected: boolean;
    message: string;
    server: string;
  }

  export interface McpCallResult {
    content?: readonly {type: string; text?: string}[];
    isError?: boolean;
  }

  export interface EngineInterface {
    clock: {after(ms: number, fn: () => void): unknown};
    command: {
      register(definition: {
        name: string;
        description: string;
        argumentHint: string;
        immediate: boolean;
      }): unknown;
      run(input: Record<string, unknown>): Promise<{text: string}>;
    };
    mcp: {
      connect(server: string): Promise<McpConnectResult>;
      call(server: string, tool: string, args: Record<string, unknown>): Promise<McpCallResult>;
    };
    prompt: {submit(input: {text: string}): Promise<{drop?: string}>};
    ui: {log(message: string, options?: {to?: string}): void; status(text: string): void};
  }

  export type HookHandler = (...args: any[]) => unknown;

  export interface HookRegister {
    (event: string, fn: HookHandler): {catch(fn: HookHandler): void};
    (event: string, filter: Record<string, unknown>, fn: HookHandler): {catch(fn: HookHandler): void};
  }

  export type Register = (on: HookRegister) => void;
}

declare module 'claude-code/testing' {
  import type {EngineInterface, HookRegister} from 'claude-code';

  export function test(
    name: string,
    fn: (dollar: EngineInterface, on: HookRegister) => unknown | Promise<unknown>,
  ): void;

  export interface TestMatcher {
    toBe(expected: unknown): void;
    toEqual(expected: unknown): void;
    toContain(item: unknown): void;
    toBeUndefined(): void;
    toBeDefined(): void;
  }

  export function expect(actual: unknown): TestMatcher;
  export namespace expect {
    function objectContaining(obj: unknown): unknown;
    function any(ctor: unknown): unknown;
  }
}
