package client

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/diamantisk/utcp-gateway/sdks/go/ephemeral-sdk/types"
)

// Client represents an Ephemeral Gateway client
type Client struct {
	config    *Config
	transport Transport
	tools     map[string]*RegisteredTool
	mu        sync.RWMutex
	eventCh   chan Event
	closeCh   chan struct{}
}

// RegisteredTool holds tool information and handler
type RegisteredTool struct {
	Name      string
	Interface types.ToolInterface
	Handler   ToolHandler
}

// ToolHandler is a function that executes a tool
type ToolHandler func(ctx context.Context, params map[string]interface{}) (interface{}, error)

// Event represents client events
type Event struct {
	Type string
	Data interface{}
}

// NewClient creates a new Ephemeral Gateway client
func NewClient(config *Config) (*Client, error) {
	if err := config.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	transport, err := createTransport(config)
	if err != nil {
		return nil, fmt.Errorf("failed to create transport: %w", err)
	}

	return &Client{
		config:    config,
		transport: transport,
		tools:     make(map[string]*RegisteredTool),
		eventCh:   make(chan Event, 100),
		closeCh:   make(chan struct{}),
	}, nil
}

// Connect establishes connection to the gateway
func (c *Client) Connect(ctx context.Context) error {
	if err := c.transport.Connect(ctx); err != nil {
		return fmt.Errorf("connection failed: %w", err)
	}

	// Send client hello
	if err := c.transport.Send(ctx, Message{
		Type: "client_hello",
		Data: map[string]interface{}{
			"session_id": c.config.SessionID,
			"tenant_id":  c.config.TenantID,
			"auth_token": c.config.getAuthToken(),
		},
	}); err != nil {
		return fmt.Errorf("failed to send hello: %w", err)
	}

	c.eventCh <- Event{Type: "connected"}
	return nil
}

// RegisterTool registers a new tool
func (c *Client) RegisterTool(ctx context.Context, name string, iface types.ToolInterface, handler ToolHandler) error {
	fullName := c.buildToolName(name)

	c.mu.Lock()
	c.tools[fullName] = &RegisteredTool{
		Name:      fullName,
		Interface: iface,
		Handler:   handler,
	}
	c.mu.Unlock()

	// Send registration message
	if err := c.transport.Send(ctx, Message{
		Type: "register_tool",
		Data: map[string]interface{}{
			"tool_name": fullName,
			"interface": iface,
		},
	}); err != nil {
		return fmt.Errorf("failed to register tool: %w", err)
	}

	c.eventCh <- Event{Type: "tool_registered", Data: fullName}
	return nil
}

// Run starts the client event loop
func (c *Client) Run(ctx context.Context) error {
	// Start heartbeat
	go c.heartbeatLoop(ctx)

	// Start message receiver
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.closeCh:
			return nil
		default:
			msg, err := c.transport.Receive(ctx)
			if err != nil {
				return fmt.Errorf("receive error: %w", err)
			}

			if err := c.handleMessage(ctx, msg); err != nil {
				// Log error but continue
				c.eventCh <- Event{Type: "error", Data: err.Error()}
			}
		}
	}
}

// Close closes the client
func (c *Client) Close() error {
	close(c.closeCh)
	return c.transport.Close()
}

// Events returns the event channel
func (c *Client) Events() <-chan Event {
	return c.eventCh
}

func (c *Client) buildToolName(name string) string {
	if c.config.ToolPrefix == "" {
		return fmt.Sprintf("ephemeral.%s", name)
	}
	return fmt.Sprintf("ephemeral.%s.%s", c.config.ToolPrefix, name)
}

func (c *Client) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(c.config.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.closeCh:
			return
		case <-ticker.C:
			_ = c.transport.Send(ctx, Message{Type: "heartbeat"})
		}
	}
}

func (c *Client) handleMessage(ctx context.Context, msg Message) error {
	switch msg.Type {
	case "invoke_assignment":
		// Handle tool invocation
		return c.handleInvocation(ctx, msg)
	case "heartbeat_ack":
		// Heartbeat acknowledged
		return nil
	case "disconnect":
		close(c.closeCh)
		return nil
	default:
		return nil
	}
}

func (c *Client) handleInvocation(ctx context.Context, msg Message) error {
	data, ok := msg.Data.(map[string]interface{})
	if !ok {
		return fmt.Errorf("invalid invocation data")
	}

	invocationID := data["invocation_id"].(string)
	toolName := data["tool_name"].(string)
	params := data["parameters"].(map[string]interface{})

	c.mu.RLock()
	tool, exists := c.tools[toolName]
	c.mu.RUnlock()

	if !exists {
		return fmt.Errorf("tool not found: %s", toolName)
	}

	// Execute in goroutine
	go func() {
		// Send started
		_ = c.transport.Send(ctx, Message{
			Type: "execution_started",
			Data: map[string]interface{}{"invocation_id": invocationID},
		})

		// Execute handler
		result, err := tool.Handler(ctx, params)

		if err != nil {
			// Send failure
			_ = c.transport.Send(ctx, Message{
				Type: "execution_failure",
				Data: map[string]interface{}{
					"invocation_id": invocationID,
					"error":         err.Error(),
				},
			})
		} else {
			// Send success
			_ = c.transport.Send(ctx, Message{
				Type: "execution_success",
				Data: map[string]interface{}{
					"invocation_id": invocationID,
					"result":        result,
				},
			})
		}
	}()

	return nil
}
