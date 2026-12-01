import { EventsClientError, EventsClientErrorCode } from "./core/errors.js"
import { EventProtocolError, EventProtocolErrorCode, type WebhookDeliveryStatus } from "./core/protocol.js"
import { OptionsError } from "./config.js"
import { SessionDeliveryError } from "./session.js"
import { StateError } from "./state.js"

export function failureDiagnostic(error: unknown): string {
  if (error instanceof OptionsError || error instanceof StateError || error instanceof SessionDeliveryError) return error.message
  if (error instanceof EventsClientError) {
    switch (error.code) {
      case EventsClientErrorCode.InvalidConfiguration:
      case EventsClientErrorCode.InvalidOptions:
        return "The MCP Events configuration is invalid."
      case EventsClientErrorCode.UnsupportedEventSchema:
        return "The event schema is unsupported or invalid."
      case EventsClientErrorCode.InvalidArguments:
        return "The subscription arguments do not match the event schema."
      case EventsClientErrorCode.EventNotFound:
        return "The event is not in the current server catalog."
      case EventsClientErrorCode.UnsupportedDeliveryMode:
        return "The event does not support the selected delivery mode."
      case EventsClientErrorCode.AlreadyWatching:
        return "The same subscription is already running."
      case EventsClientErrorCode.LimitExceeded:
        return "An MCP Events safety limit was reached."
      case EventsClientErrorCode.ConnectionFailed:
        return "The MCP Events server could not be reached."
      case EventsClientErrorCode.InvalidResponse:
        return "The MCP Events server returned an invalid response."
      case EventsClientErrorCode.ConsumerRejected:
      case EventsClientErrorCode.CheckpointFailed:
        return "The event could not be stored safely. Delivery is paused."
      case EventsClientErrorCode.SubscriptionTerminated:
        return "The server ended the subscription."
      case EventsClientErrorCode.RetryExhausted:
        return "The MCP Events retry limit was reached."
      case EventsClientErrorCode.Closed:
      case EventsClientErrorCode.Stopped:
        return "The MCP Events client is stopped."
      default:
        return "The MCP Events operation failed."
    }
  }
  if (error instanceof EventProtocolError) {
    switch (error.code) {
      case EventProtocolErrorCode.MethodNotFound:
        return "The server does not expose the requested MCP Events method."
      case EventProtocolErrorCode.InvalidParams:
        return "The server rejected the subscription parameters."
      case EventProtocolErrorCode.NotFound:
        return "The server no longer offers the event."
      case EventProtocolErrorCode.Forbidden:
        return "The server denied access to the event."
      case EventProtocolErrorCode.ResourceExhausted:
        return "The server is rate-limited or out of capacity."
      case EventProtocolErrorCode.Unsupported:
        return "The server does not support the requested event feature."
      case EventProtocolErrorCode.CallbackEndpointError:
        return "The webhook endpoint could not be verified or reached."
      case EventProtocolErrorCode.HeaderMismatch:
        return "The event routing headers no longer match the server catalog."
      default:
        return "The MCP Events server returned an error."
    }
  }
  return "The MCP Events operation failed."
}

export function webhookDiagnostic(status: WebhookDeliveryStatus): string | undefined {
  if (!status.active) return "Webhook delivery is suspended; the next refresh will try to resume it."
  if (status.throttled) return "The server is delaying webhook delivery because of rate limits."
  if (!status.lastError) return undefined
  switch (status.lastError) {
    case "connection_refused":
      return "The webhook endpoint refused the connection."
    case "timeout":
      return "The webhook endpoint timed out."
    case "tls_error":
      return "The webhook TLS connection failed."
    case "http_4xx":
      return "The webhook endpoint rejected delivery."
    case "http_5xx":
      return "The webhook endpoint returned a server error."
    case "challenge_failed":
      return "Webhook endpoint verification failed."
  }
}
