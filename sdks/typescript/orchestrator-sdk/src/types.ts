/**
 * Orchestrator SDK Types - gRPC-based
 */

import type { Struct } from 'google-protobuf/google/protobuf/struct_pb';

/**
 * Client configuration
 */
export interface OrchestratorConfig {
  /** gRPC endpoint (e.g., "localhost:50052") */
  endpoint: string;

  /** TLS credentials (optional) */
  credentials?: any;

  /** gRPC options */
  grpcOptions?: Record<string, any>;
}

/**
 * Flow execution options
 */
export interface ExecuteFlowOptions {
  /** Flow name to execute */
  flowName: string;

  /** Flow input parameters */
  inputs: Record<string, any>;

  /** Session ID (optional, auto-generated if not provided) */
  sessionId?: string;

  /** Enable streaming partial responses */
  streamPartials?: boolean;

  /** Scope for tool access */
  scope?: string;

  /** Trace ID for distributed tracing */
  traceId?: string;
}

/**
 * Flow session for bidirectional communication
 */
export interface FlowSession {
  /** Session ID */
  sessionId: string;

  /** Send input to running flow */
  sendInput(data: Record<string, any>): Promise<void>;

  /** Cancel the flow */
  cancel(): Promise<void>;
}

/**
 * Flow started event
 */
export interface FlowStarted {
  sessionId: string;
  flowName: string;
  startedAt: Date;
}

/**
 * Flow partial response (streaming update)
 */
export interface FlowPartial {
  data: Record<string, any>;
  stage: string;
  contentType: string;
  timestamp: Date;
}

/**
 * Flow output (final result)
 */
export interface FlowOutput {
  data: Record<string, any>;
  actionsTaken: string[];
  durationMs: number;
  completedAt: Date;
}

/**
 * Flow deferred (human-in-loop)
 */
export interface FlowDeferred {
  resumeToken: string;
  reason: string;
  context: Record<string, any>;
  ttlSeconds: number;
  deferredAt: Date;
}

/**
 * Flow failed
 */
export interface FlowFailed {
  errorCode: string;
  errorMessage: string;
  stage: string;
  context: Record<string, any>;
  failedAt: Date;
}

/**
 * Flow log message
 */
export interface FlowLog {
  level: string;
  message: string;
  timestamp: Date;
  metadata: Record<string, any>;
}

/**
 * Flow info (metadata)
 */
export interface FlowInfo {
  name: string;
  description: string;
  version: string;
  inputs: FlowParameter[];
  outputs: FlowParameter[];
  tags: string[];
  enabled: boolean;
  requiredScope: string;
}

/**
 * Flow parameter definition
 */
export interface FlowParameter {
  name: string;
  type: string;
  required: boolean;
  description: string;
  defaultValue?: any;
}

/**
 * Message handler interface
 */
export interface MessageHandler {
  /** Get block handlers */
  getBlockHandlers(): BlockHandler[];

  /** Handle text response */
  handleText(text: string): Promise<void>;

  /** Handle streaming partial */
  handlePartial(partial: FlowPartial): Promise<void>;

  /** Handle final output */
  handleOutput(output: FlowOutput): Promise<void>;

  /** Handle flow started */
  handleFlowStarted(started: FlowStarted): Promise<void>;

  /** Handle deferred flow */
  handleDeferred(deferred: FlowDeferred): Promise<void>;

  /** Handle flow failed */
  handleFailed?(failed: FlowFailed): Promise<void>;

  /** Handle flow log */
  handleLog?(log: FlowLog): Promise<void>;
}

/**
 * Block handler interface for structured content
 */
export interface BlockHandler {
  /** Check if can handle this block type */
  canHandle(blockType: string): boolean;

  /** Handle a block and return result */
  handleBlock(blockType: string, data: Record<string, any>): BlockResult;

  /** Get metadata */
  metadata(): BlockHandlerMetadata;
}

/**
 * Block handler metadata
 */
export interface BlockHandlerMetadata {
  blockTypes: string[];
  name: string;
  description: string;
}

/**
 * Block result
 */
export interface BlockResult {
  blockType: string;
  renderedData: any;
  actions: BlockAction[];
}

/**
 * Block action
 */
export interface BlockAction {
  actionId: string;
  actionType: string;
  label: string;
  data: any;
}

/**
 * Resume flow options
 */
export interface ResumeFlowOptions {
  resumeToken: string;
  resumeData: Record<string, any>;
  traceId?: string;
}
