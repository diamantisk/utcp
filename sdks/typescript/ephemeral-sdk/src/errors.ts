/**
 * Error definitions
 */

export class EphemeralError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'EphemeralError';
  }
}

export class ConnectionError extends EphemeralError {
  constructor(message: string) {
    super(message);
    this.name = 'ConnectionError';
  }
}

export class AuthenticationError extends EphemeralError {
  constructor(message: string) {
    super(message);
    this.name = 'AuthenticationError';
  }
}

export class ToolRegistrationError extends EphemeralError {
  constructor(message: string) {
    super(message);
    this.name = 'ToolRegistrationError';
  }
}

export class InvocationError extends EphemeralError {
  constructor(message: string) {
    super(message);
    this.name = 'InvocationError';
  }
}
