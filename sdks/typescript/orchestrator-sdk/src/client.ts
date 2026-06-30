/**
 * UTCP Orchestrator Client - gRPC-based
 */

import * as grpc from '@grpc/grpc-js';
import * as protoLoader from '@grpc/proto-loader';
import { v4 as uuidv4 } from 'uuid';
import * as path from 'path';
import type {
  OrchestratorConfig,
  ExecuteFlowOptions,
  FlowSession,
  MessageHandler,
  FlowStarted,
  FlowPartial,
  FlowOutput,
  FlowDeferred,
  FlowFailed,
  FlowLog,
  FlowInfo,
  ResumeFlowOptions,
} from './types';

/**
 * Orchestrator Client
 *
 * Example:
 * ```typescript
 * const handler = new MyMessageHandler();
 * const client = new OrchestratorClient({
 *   endpoint: 'localhost:50052',
 * }, handler);
 *
 * const session = await client.executeFlow({
 *   flowName: 'my_chat_flow',
 *   inputs: { userId: '123' },
 *   streamPartials: true,
 * });
 *
 * // Later, send input
 * await session.sendInput({ message: 'Hello' });
 * ```
 */
export class OrchestratorClient {
  private client: any;
  private messageHandler: MessageHandler;
  private config: OrchestratorConfig;

  constructor(config: OrchestratorConfig, messageHandler: MessageHandler) {
    this.config = config;
    this.messageHandler = messageHandler;
    this.initializeClient();
  }

  private initializeClient(): void {
    // Load proto definition
    const PROTO_PATH = path.join(__dirname, '../../../proto/orchestrator/v1/orchestrator.proto');

    const packageDefinition = protoLoader.loadSync(PROTO_PATH, {
      keepCase: true,
      longs: String,
      enums: String,
      defaults: true,
      oneofs: true,
      includeDirs: [path.join(__dirname, '../../../proto')],
    });

    const protoDescriptor = grpc.loadPackageDefinition(packageDefinition) as any;
    const orchestratorProto = protoDescriptor.orchestrator.v1;

    // Create client
    const credentials = this.config.credentials || grpc.credentials.createInsecure();

    this.client = new orchestratorProto.FlowOrchestratorV1(
      this.config.endpoint,
      credentials,
      this.config.grpcOptions
    );
  }

  /**
   * Execute a flow with bidirectional streaming
   */
  async executeFlow(options: ExecuteFlowOptions): Promise<FlowSession> {
    const sessionId = options.sessionId || uuidv4();

    // Create bidirectional stream
    const call = this.client.ExecuteFlow();

    // Send StartFlow message
    call.write({
      start: {
        flow_name: options.flowName,
        inputs: this.toProtoStruct(options.inputs),
        session_id: sessionId,
        stream_partials: options.streamPartials ?? true,
        scope: options.scope || '',
        trace_id: options.traceId || uuidv4(),
      },
    });

    // Handle responses
    this.handleResponseStream(call);

    // Return session for sending inputs
    return {
      sessionId,
      sendInput: async (data: Record<string, any>) => {
        call.write({
          input: {
            session_id: sessionId,
            data: this.toProtoStruct(data),
          },
        });
      },
      cancel: async () => {
        call.write({
          cancel: {
            session_id: sessionId,
          },
        });
        call.end();
      },
    };
  }

  /**
   * Handle response stream
   */
  private handleResponseStream(call: any): void {
    call.on('data', async (response: any) => {
      try {
        if (response.started) {
          await this.handleStarted(response.started);
        } else if (response.partial) {
          await this.handlePartial(response.partial);
        } else if (response.output) {
          await this.handleOutput(response.output);
        } else if (response.deferred) {
          await this.handleDeferred(response.deferred);
        } else if (response.failed) {
          await this.handleFailed(response.failed);
        } else if (response.log) {
          await this.handleLog(response.log);
        }
      } catch (error) {
        console.error('Error handling response:', error);
      }
    });

    call.on('error', (error: Error) => {
      console.error('Stream error:', error);
    });

    call.on('end', () => {
      console.log('Stream ended');
    });
  }

  /**
   * List available flows
   */
  async listFlows(query?: string, tags?: string[]): Promise<FlowInfo[]> {
    return new Promise((resolve, reject) => {
      this.client.ListFlows(
        {
          query: query || '',
          tags: tags || [],
          include_disabled: false,
        },
        (error: Error | null, response: any) => {
          if (error) {
            reject(error);
          } else {
            const flows: FlowInfo[] = response.flows.map((f: any) => ({
              name: f.name,
              description: f.description,
              version: f.version,
              inputs: f.inputs || [],
              outputs: f.outputs || [],
              tags: f.tags || [],
              enabled: f.enabled,
              requiredScope: f.required_scope || '',
            }));
            resolve(flows);
          }
        }
      );
    });
  }

  /**
   * Resume a deferred flow
   */
  async resumeFlow(options: ResumeFlowOptions): Promise<void> {
    const call = this.client.ResumeFlow({
      resume_token: options.resumeToken,
      resume_data: this.toProtoStruct(options.resumeData),
      trace_id: options.traceId || uuidv4(),
    });

    this.handleResponseStream(call);
  }

  /**
   * Validate a flow definition
   */
  async validateFlow(flowYaml: string): Promise<{
    valid: boolean;
    errors: string[];
    warnings: string[];
    flowInfo?: FlowInfo;
  }> {
    return new Promise((resolve, reject) => {
      this.client.ValidateFlow(
        { flow_yaml: flowYaml },
        (error: Error | null, response: any) => {
          if (error) {
            reject(error);
          } else {
            resolve({
              valid: response.valid,
              errors: response.errors || [],
              warnings: response.warnings || [],
              flowInfo: response.flow_info
                ? {
                    name: response.flow_info.name,
                    description: response.flow_info.description,
                    version: response.flow_info.version,
                    inputs: response.flow_info.inputs || [],
                    outputs: response.flow_info.outputs || [],
                    tags: response.flow_info.tags || [],
                    enabled: response.flow_info.enabled,
                    requiredScope: response.flow_info.required_scope || '',
                  }
                : undefined,
            });
          }
        }
      );
    });
  }

  /**
   * Handle started event
   */
  private async handleStarted(started: any): Promise<void> {
    const event: FlowStarted = {
      sessionId: started.session_id,
      flowName: started.flow_name,
      startedAt: this.toDate(started.started_at),
    };

    await this.messageHandler.handleFlowStarted(event);
  }

  /**
   * Handle partial response
   */
  private async handlePartial(partial: any): Promise<void> {
    const event: FlowPartial = {
      data: this.fromProtoStruct(partial.data),
      stage: partial.stage,
      contentType: partial.content_type,
      timestamp: this.toDate(partial.timestamp),
    };

    await this.messageHandler.handlePartial(event);
  }

  /**
   * Handle output
   */
  private async handleOutput(output: any): Promise<void> {
    const event: FlowOutput = {
      data: this.fromProtoStruct(output.data),
      actionsTaken: output.actions_taken || [],
      durationMs: parseInt(output.duration_ms),
      completedAt: this.toDate(output.completed_at),
    };

    await this.messageHandler.handleOutput(event);
  }

  /**
   * Handle deferred
   */
  private async handleDeferred(deferred: any): Promise<void> {
    const event: FlowDeferred = {
      resumeToken: deferred.resume_token,
      reason: deferred.reason,
      context: this.fromProtoStruct(deferred.context),
      ttlSeconds: parseInt(deferred.ttl_seconds),
      deferredAt: this.toDate(deferred.deferred_at),
    };

    await this.messageHandler.handleDeferred(event);
  }

  /**
   * Handle failed
   */
  private async handleFailed(failed: any): Promise<void> {
    const event: FlowFailed = {
      errorCode: failed.error_code,
      errorMessage: failed.error_message,
      stage: failed.stage,
      context: this.fromProtoStruct(failed.context),
      failedAt: this.toDate(failed.failed_at),
    };

    if (this.messageHandler.handleFailed) {
      await this.messageHandler.handleFailed(event);
    } else {
      console.error('Flow failed:', event);
    }
  }

  /**
   * Handle log
   */
  private async handleLog(log: any): Promise<void> {
    const event: FlowLog = {
      level: log.level,
      message: log.message,
      timestamp: this.toDate(log.timestamp),
      metadata: this.fromProtoStruct(log.metadata),
    };

    if (this.messageHandler.handleLog) {
      await this.messageHandler.handleLog(event);
    } else {
      console.log(`[${event.level}] ${event.message}`);
    }
  }

  /**
   * Convert JS object to protobuf Struct
   */
  private toProtoStruct(obj: Record<string, any>): any {
    const fields: Record<string, any> = {};

    for (const [key, value] of Object.entries(obj)) {
      fields[key] = this.toProtoValue(value);
    }

    return { fields };
  }

  /**
   * Convert JS value to protobuf Value
   */
  private toProtoValue(value: any): any {
    if (value === null || value === undefined) {
      return { null_value: 0 };
    } else if (typeof value === 'boolean') {
      return { bool_value: value };
    } else if (typeof value === 'number') {
      return { number_value: value };
    } else if (typeof value === 'string') {
      return { string_value: value };
    } else if (Array.isArray(value)) {
      return {
        list_value: {
          values: value.map((v) => this.toProtoValue(v)),
        },
      };
    } else if (typeof value === 'object') {
      return { struct_value: this.toProtoStruct(value) };
    }

    return { null_value: 0 };
  }

  /**
   * Convert protobuf Struct to JS object
   */
  private fromProtoStruct(struct: any): Record<string, any> {
    if (!struct || !struct.fields) {
      return {};
    }

    const result: Record<string, any> = {};

    for (const [key, value] of Object.entries(struct.fields)) {
      result[key] = this.fromProtoValue(value);
    }

    return result;
  }

  /**
   * Convert protobuf Value to JS value
   */
  private fromProtoValue(value: any): any {
    if (!value) return null;

    if (value.null_value !== undefined) return null;
    if (value.bool_value !== undefined) return value.bool_value;
    if (value.number_value !== undefined) return value.number_value;
    if (value.string_value !== undefined) return value.string_value;
    if (value.list_value) {
      return value.list_value.values.map((v: any) => this.fromProtoValue(v));
    }
    if (value.struct_value) {
      return this.fromProtoStruct(value.struct_value);
    }

    return null;
  }

  /**
   * Convert protobuf Timestamp to Date
   */
  private toDate(timestamp: any): Date {
    if (!timestamp) return new Date();

    const seconds = parseInt(timestamp.seconds || '0');
    const nanos = parseInt(timestamp.nanos || '0');

    return new Date(seconds * 1000 + nanos / 1000000);
  }

  /**
   * Close the client
   */
  close(): void {
    this.client.close();
  }
}
