export interface ReloadServerState {
  openStreams: number;
  streamOpens: number;
  abortedStreams: number;
  notifications: number;
  timers: number;
}
export interface ReloadServerFixture {
  url: string;
  state: ReloadServerState;
  close: () => Promise<void>;
}
export function startReloadServer(options?: {streamDelayMs?: number; onStreamOpen?: () => void}): Promise<ReloadServerFixture>;
