/*
 * Ported/adapted from agy-mcp-events core (stronger request normalization).
 * Copyright (c) 2026 agy-mcp-events contributors
 * SPDX-License-Identifier: MIT
 */
import {ProtocolError, SdkError, SdkErrorCode} from '@modelcontextprotocol/client';
import {EventsClientError, EventsClientErrorCode as ErrorCode} from './errors.js';
import {EventProtocolError} from './protocol.js';

const permanentSdkCodes = new Set<SdkErrorCode>([
  SdkErrorCode.CapabilityNotSupported,
  SdkErrorCode.MethodNotSupportedByProtocolVersion,
  SdkErrorCode.ClientHttpAuthentication,
  SdkErrorCode.ClientHttpForbidden,
]);

function isPermanentSdkFailure(error: SdkError): boolean {
  if (permanentSdkCodes.has(error.code)) return true;
  if (error.code !== SdkErrorCode.EraNegotiationFailed) return false;
  const status = typeof error.data === 'object' && error.data !== null && 'status' in error.data
    ? (error.data as {status?: unknown}).status : undefined;
  if (status === 401 || status === 403) return true;
  return error.message.includes('the server did not offer pinned protocol version')
    || error.message.includes('the server gave no modern evidence and this client supports no pre-2026-07-28 protocol version')
    || error.message.includes('supportedProtocolVersions have no modern overlap');
}

function errorDetail(error: unknown): string {
  const message = error instanceof Error ? error.message : typeof error === 'string' ? error : '';
  return message === '' ? '' : `: ${message}`;
}

export function normalizeRequestError(error: unknown, request?: string): EventsClientError | EventProtocolError {
  if (error instanceof EventsClientError || error instanceof EventProtocolError) return error;
  if (error instanceof ProtocolError) return new EventProtocolError(error, {cause: error});
  const where = request === undefined ? '' : ` (${request})`;
  if (error instanceof SdkError) {
    if (error.code === SdkErrorCode.InvalidResult || error.code === SdkErrorCode.UnsupportedResultType) {
      return new EventsClientError(ErrorCode.InvalidResponse, `Invalid MCP Events response${where}${errorDetail(error)}`, {cause: error});
    }
    if (isPermanentSdkFailure(error)) {
      return new EventsClientError(ErrorCode.ConnectionFailed, `MCP Events server compatibility or access check failed${where}${errorDetail(error)}`, {cause: error});
    }
  }
  return new EventsClientError(ErrorCode.RequestFailed, `MCP Events request failed${where}${errorDetail(error)}`, {cause: error});
}
