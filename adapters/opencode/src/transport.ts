import { readFile } from "node:fs/promises"
import { resolve } from "node:path"
import type { Transport } from "@modelcontextprotocol/client"
import { getDefaultEnvironment, StdioClientTransport } from "@modelcontextprotocol/client/stdio"
import type { ServerConfig, WebhookConfig } from "./config.js"
import { OptionsError } from "./config.js"
import { createHttpTransport } from "./core/wire.js"
import { WebhookReceiver } from "./core/webhook.js"

type EnvironmentInput = Record<string, string | { env: string; prefix?: string | undefined }> | undefined

function environment(input: EnvironmentInput): Record<string, string> {
  return Object.fromEntries(Object.entries(input ?? {}).map(([key, value]) => {
    if (typeof value === "string") return [key, value]
    const resolved = process.env[value.env]
    if (resolved === undefined) throw new OptionsError(`Environment variable ${value.env} is not set`)
    return [key, `${value.prefix ?? ""}${resolved}`]
  }))
}

export async function readTokenFile(path: string): Promise<string> {
  try {
    const token = (await readFile(resolve(path), "utf8")).trim()
    if (!token) throw new OptionsError("The MCP Events token file is empty")
    return token
  } catch (error) {
    if (error instanceof OptionsError) throw error
    throw new OptionsError("The MCP Events token file could not be read", { cause: error })
  }
}

export function createServerTransport(server: ServerConfig, baseDirectory: string): Transport {
  if (server.transport === "stdio") {
    return new StdioClientTransport({
      command: server.command,
      ...(server.args === undefined ? {} : { args: server.args }),
      cwd: resolve(baseDirectory, server.cwd ?? "."),
      env: { ...getDefaultEnvironment(), ...environment(server.env) },
      stderr: "ignore",
    })
  }

  const headers = new Headers(environment(server.headers))
  if (server.tokenFile === undefined) {
    return createHttpTransport(new URL(server.url), { requestInit: { headers } })
  }
  return createHttpTransport(new URL(server.url), {
    requestInit: { headers },
    authProvider: {
      token: () => readTokenFile(resolve(baseDirectory, server.tokenFile!)),
      onUnauthorized: async () => {},
    },
  })
}

export async function createReceiver(config: WebhookConfig, baseDirectory: string): Promise<WebhookReceiver> {
  const tls = config.keyFile && config.certFile
    ? {
        key: await readFile(resolve(baseDirectory, config.keyFile), "utf8"),
        cert: await readFile(resolve(baseDirectory, config.certFile), "utf8"),
      }
    : undefined
  return new WebhookReceiver({
    publicUrl: config.publicUrl,
    host: config.host,
    port: config.port,
    maxBodyBytes: config.maxBodyBytes,
    maxPendingDeliveries: config.maxPendingDeliveries,
    maxRegistrations: config.maxRegistrations,
    maxTrackedDeliveries: config.maxTrackedDeliveries,
    deduplicationTtlMs: config.deduplicationTtlMs,
    requestTimeoutMs: config.requestTimeoutMs,
    ...(tls === undefined ? {} : { tls }),
  })
}

