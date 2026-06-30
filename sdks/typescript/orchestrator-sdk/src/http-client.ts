import {
  ChatMessage,
  ChatResponse,
  FlowExecuteRequest,
  FlowExecuteResponse,
} from './types';

/**
 * HTTP Client for orchestrator (fallback for non-streaming requests)
 */
export class OrchestratorHttpClient {
  private baseUrl: string;
  private accessToken?: string;

  constructor(baseUrl: string, accessToken?: string) {
    this.baseUrl = baseUrl.replace(/\/$/, ''); // Remove trailing slash
    this.accessToken = accessToken;
  }

  /**
   * Send chat message (non-streaming)
   */
  async chat(
    message: string,
    sessionId: string,
    history: ChatMessage[] = []
  ): Promise<ChatResponse> {
    const response = await this.post('/chat', {
      message,
      session_id: sessionId,
      history,
    });

    return response as ChatResponse;
  }

  /**
   * Execute flow
   */
  async executeFlow(request: FlowExecuteRequest): Promise<FlowExecuteResponse> {
    const response = await this.post('/flow/execute', {
      flow_name: request.flowName,
      params: request.params,
      session_id: request.sessionId,
      timeout_ms: request.timeout,
    });

    return response as FlowExecuteResponse;
  }

  /**
   * Get conversation history
   */
  async getHistory(sessionId: string): Promise<ChatMessage[]> {
    const response = await this.get(`/chat/history/${sessionId}`);
    return response.history as ChatMessage[];
  }

  /**
   * Clear conversation history
   */
  async clearHistory(sessionId: string): Promise<void> {
    await this.delete(`/chat/history/${sessionId}`);
  }

  /**
   * POST request
   */
  private async post(path: string, body: any): Promise<any> {
    const url = `${this.baseUrl}${path}`;

    const headers: Record<string, string> = {
      'Content-Type': 'application/json',
    };

    if (this.accessToken) {
      headers['Authorization'] = `Bearer ${this.accessToken}`;
    }

    const response = await fetch(url, {
      method: 'POST',
      headers,
      body: JSON.stringify(body),
    });

    if (!response.ok) {
      const error = await response.text();
      throw new Error(`HTTP ${response.status}: ${error}`);
    }

    return response.json();
  }

  /**
   * GET request
   */
  private async get(path: string): Promise<any> {
    const url = `${this.baseUrl}${path}`;

    const headers: Record<string, string> = {};

    if (this.accessToken) {
      headers['Authorization'] = `Bearer ${this.accessToken}`;
    }

    const response = await fetch(url, {
      method: 'GET',
      headers,
    });

    if (!response.ok) {
      const error = await response.text();
      throw new Error(`HTTP ${response.status}: ${error}`);
    }

    return response.json();
  }

  /**
   * DELETE request
   */
  private async delete(path: string): Promise<void> {
    const url = `${this.baseUrl}${path}`;

    const headers: Record<string, string> = {};

    if (this.accessToken) {
      headers['Authorization'] = `Bearer ${this.accessToken}`;
    }

    const response = await fetch(url, {
      method: 'DELETE',
      headers,
    });

    if (!response.ok) {
      const error = await response.text();
      throw new Error(`HTTP ${response.status}: ${error}`);
    }
  }
}
