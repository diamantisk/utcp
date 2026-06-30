/**
 * Client configuration
 */

export interface ClientConfig {
  endpoint: string;
  sessionId?: string;
  tenantId?: string;
  jwtToken?: string;
  apiKey?: string;
  useTLS?: boolean;
  transport?: 'websocket' | 'grpc';
  heartbeatInterval?: number; // milliseconds
  connectTimeout?: number; // milliseconds
  toolPrefix?: string;
}

export const defaultConfig: Partial<ClientConfig> = {
  endpoint: '127.0.0.1:50053',
  useTLS: false,
  transport: 'websocket',
  heartbeatInterval: 30000,
  connectTimeout: 10000,
  toolPrefix: 'local',
};

export function validateConfig(config: ClientConfig): void {
  if (!config.endpoint) {
    throw new Error('Endpoint is required');
  }

  if (!config.jwtToken && !config.apiKey) {
    throw new Error('Authentication required (JWT token or API key)');
  }

  if (!config.sessionId && !config.tenantId) {
    throw new Error('Scope required (session ID or tenant ID)');
  }
}
