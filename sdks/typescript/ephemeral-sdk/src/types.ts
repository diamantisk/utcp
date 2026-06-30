/**
 * Type definitions
 */

export enum ParamType {
  String = 'string',
  Integer = 'integer',
  Number = 'number',
  Boolean = 'boolean',
  Array = 'array',
  Object = 'object',
  Null = 'null',
}

export interface Param {
  name: string;
  type: ParamType;
  description?: string;
  required?: boolean;
  default?: any;
}

export interface ToolExample {
  description: string;
  input: Record<string, any>;
  output: Record<string, any>;
}

export interface ToolInterface {
  description: string;
  inputParams: Param[];
  outputParams: Param[];
  examples?: ToolExample[];
  tags?: string[];
  metadata?: Record<string, any>;
}

export type ToolHandler = (params: Record<string, any>) => Promise<any>;

export interface StreamingContext {
  sendPartial(data: any): void;
  sendLog(level: 'debug' | 'info' | 'warn' | 'error', message: string): void;
  sendMetrics(metrics: Record<string, number>): void;
  sendProgress(current: number, total: number, message?: string): void;
}
