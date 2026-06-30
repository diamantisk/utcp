/**
 * Ephemeral Gateway client
 */

import WebSocket from 'ws';
import { ClientConfig, defaultConfig, validateConfig } from './config';
import { ToolInterface, ToolHandler } from './types';
import { ConnectionError, ToolRegistrationError } from './errors';

interface RegisteredTool {
  name: string;
  interface: ToolInterface;
  handler: ToolHandler;
}

export class EphemeralClient {
  private config: ClientConfig;
  private ws: WebSocket | null = null;
  private tools: Map<string, RegisteredTool> = new Map();
  private heartbeatTimer: NodeJS.Timeout | null = null;
  private connected = false;

  constructor(config: ClientConfig) {
    this.config = { ...defaultConfig, ...config };
    validateConfig(this.config);
  }

  async connect(): Promise<void> {
    const protocol = this.config.useTLS ? 'wss' : 'ws';
    const url = `${protocol}://${this.config.endpoint}/ws`;

    console.log(`Connecting to ${url}...`);

    return new Promise((resolve, reject) => {
      this.ws = new WebSocket(url);

      this.ws.on('open', () => {
        console.log('WebSocket connected');

        // Send client hello
        this.send({
          type: 'client_hello',
          data: {
            session_id: this.config.sessionId,
            tenant_id: this.config.tenantId,
            auth_token: this.config.jwtToken || this.config.apiKey,
          },
        });

        this.connected = true;
        this.startHeartbeat();
        resolve();
      });

      this.ws.on('error', (error) => {
        console.error('WebSocket error:', error);
        reject(new ConnectionError(`Connection failed: ${error.message}`));
      });

      this.ws.on('close', () => {
        console.log('WebSocket closed');
        this.connected = false;
        this.stopHeartbeat();
      });

      this.ws.on('message', (data) => {
        this.handleMessage(JSON.parse(data.toString()));
      });
    });
  }

  async disconnect(): Promise<void> {
    this.stopHeartbeat();

    if (this.ws) {
      this.ws.close();
      this.ws = null;
    }

    this.connected = false;
  }

  async registerTool(
    name: string,
    toolInterface: ToolInterface,
    handler: ToolHandler
  ): Promise<void> {
    const fullName = this.buildToolName(name);

    console.log(`Registering tool: ${fullName}`);

    this.tools.set(fullName, {
      name: fullName,
      interface: toolInterface,
      handler,
    });

    this.send({
      type: 'register_tool',
      data: {
        tool_name: fullName,
        interface: toolInterface,
      },
    });

    console.log(`Tool registered: ${fullName}`);
  }

  async unregisterTool(name: string): Promise<void> {
    const fullName = this.buildToolName(name);

    this.tools.delete(fullName);

    this.send({
      type: 'unregister_tool',
      data: {
        tool_name: fullName,
      },
    });

    console.log(`Tool unregistered: ${fullName}`);
  }

  private buildToolName(name: string): string {
    if (name.startsWith('ephemeral.')) {
      return name;
    }

    return `ephemeral.${this.config.toolPrefix}.${name}`;
  }

  private send(message: any): void {
    if (!this.ws || !this.connected) {
      throw new ConnectionError('Not connected');
    }

    this.ws.send(JSON.stringify(message));
  }

  private handleMessage(message: any): void {
    switch (message.type) {
      case 'invoke_assignment':
        this.handleInvocation(message.data);
        break;

      case 'heartbeat_ack':
        // Heartbeat acknowledged
        break;

      case 'disconnect':
        console.log(`Server disconnect: ${message.data?.reason}`);
        this.disconnect();
        break;

      default:
        // Unknown message type
        break;
    }
  }

  private async handleInvocation(data: any): Promise<void> {
    const { invocation_id, tool_name, parameters } = data;

    const tool = this.tools.get(tool_name);

    if (!tool) {
      console.warn(`Tool not found: ${tool_name}`);

      this.send({
        type: 'execution_failure',
        data: {
          invocation_id,
          error: `Tool not found: ${tool_name}`,
        },
      });

      return;
    }

    try {
      // Send started
      this.send({
        type: 'execution_started',
        data: { invocation_id },
      });

      // Execute handler
      const result = await tool.handler(parameters);

      // Send success
      this.send({
        type: 'execution_success',
        data: {
          invocation_id,
          result,
        },
      });
    } catch (error: any) {
      // Send failure
      this.send({
        type: 'execution_failure',
        data: {
          invocation_id,
          error: error.message || String(error),
        },
      });
    }
  }

  private startHeartbeat(): void {
    const interval = this.config.heartbeatInterval || 30000;

    this.heartbeatTimer = setInterval(() => {
      if (this.connected) {
        this.send({ type: 'heartbeat' });
      }
    }, interval);
  }

  private stopHeartbeat(): void {
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }
  }
}
