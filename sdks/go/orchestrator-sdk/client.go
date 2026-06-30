// Package orchestratorsdk provides a Go client for UTCP Flow Orchestrator
package orchestratorsdk

import (
	"context"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/diamantisk/utcp_gateway/proto/orchestrator/v1"
)

// Config holds the orchestrator client configuration
type Config struct {
	Endpoint string
	Options  []grpc.DialOption
}

// MessageHandler handles responses from the orchestrator
type MessageHandler interface {
	GetBlockHandlers() []BlockHandler
	HandleText(text string) error
	HandlePartial(partial *FlowPartial) error
	HandleOutput(output *FlowOutput) error
	HandleFlowStarted(started *FlowStarted) error
	HandleDeferred(deferred *FlowDeferred) error
	HandleFailed(failed *FlowFailed) error
	HandleLog(log *FlowLog) error
}

// BlockHandler handles structured blocks
type BlockHandler interface {
	CanHandle(blockType string) bool
	HandleBlock(blockType string, data map[string]interface{}) (*BlockResult, error)
	Metadata() BlockHandlerMetadata
}

// BlockHandlerMetadata describes a block handler
type BlockHandlerMetadata struct {
	BlockTypes  []string
	Name        string
	Description string
}

// BlockResult is the result of processing a block
type BlockResult struct {
	BlockType    string
	RenderedData interface{}
	Actions      []BlockAction
}

// BlockAction represents an action on a block
type BlockAction struct {
	ActionID   string
	ActionType string
	Label      string
	Data       interface{}
}

// FlowStarted event
type FlowStarted struct {
	SessionID string
	FlowName  string
	StartedAt time.Time
}

// FlowPartial streaming update
type FlowPartial struct {
	Data        map[string]interface{}
	Stage       string
	ContentType string
	Timestamp   time.Time
}

// FlowOutput final result
type FlowOutput struct {
	Data         map[string]interface{}
	ActionsTaken []string
	DurationMs   int64
	CompletedAt  time.Time
}

// FlowDeferred human-in-loop
type FlowDeferred struct {
	ResumeToken string
	Reason      string
	Context     map[string]interface{}
	TTLSeconds  int64
	DeferredAt  time.Time
}

// FlowFailed error
type FlowFailed struct {
	ErrorCode    string
	ErrorMessage string
	Stage        string
	Context      map[string]interface{}
	FailedAt     time.Time
}

// FlowLog message
type FlowLog struct {
	Level     string
	Message   string
	Timestamp time.Time
	Metadata  map[string]interface{}
}

// FlowSession represents an active flow session
type FlowSession struct {
	SessionID string
	stream    pb.FlowOrchestratorV1_ExecuteFlowClient
}

// SendInput sends input to the running flow
func (s *FlowSession) SendInput(ctx context.Context, data map[string]interface{}) error {
	structData, err := structpb.NewStruct(data)
	if err != nil {
		return fmt.Errorf("failed to convert data: %w", err)
	}

	req := &pb.FlowRequest{
		Msg: &pb.FlowRequest_Input{
			Input: &pb.FlowInput{
				SessionId: s.SessionID,
				Data:      structData.Fields,
			},
		},
	}

	return s.stream.Send(req)
}

// Cancel cancels the flow
func (s *FlowSession) Cancel(ctx context.Context) error {
	req := &pb.FlowRequest{
		Msg: &pb.FlowRequest_Cancel{
			Cancel: &pb.CancelFlow{
				SessionId: s.SessionID,
			},
		},
	}

	if err := s.stream.Send(req); err != nil {
		return err
	}

	return s.stream.CloseSend()
}

// Client is the orchestrator client
type Client struct {
	conn    *grpc.ClientConn
	client  pb.FlowOrchestratorV1Client
	handler MessageHandler
}

// NewClient creates a new orchestrator client
func NewClient(ctx context.Context, config Config, handler MessageHandler) (*Client, error) {
	opts := config.Options
	if opts == nil {
		opts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}

	conn, err := grpc.DialContext(ctx, config.Endpoint, opts...)
	if err != nil {
		return nil, fmt.Errorf("failed to connect: %w", err)
	}

	return &Client{
		conn:    conn,
		client:  pb.NewFlowOrchestratorV1Client(conn),
		handler: handler,
	}, nil
}

// ExecuteFlow executes a flow with bidirectional streaming
func (c *Client) ExecuteFlow(ctx context.Context, flowName string, inputs map[string]interface{}, sessionID string, streamPartials bool) (*FlowSession, error) {
	stream, err := c.client.ExecuteFlow(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create stream: %w", err)
	}

	// Convert inputs to protobuf Struct
	structInputs, err := structpb.NewStruct(inputs)
	if err != nil {
		return nil, fmt.Errorf("failed to convert inputs: %w", err)
	}

	// Send StartFlow message
	req := &pb.FlowRequest{
		Msg: &pb.FlowRequest_Start{
			Start: &pb.StartFlow{
				FlowName:       flowName,
				Inputs:         structInputs.Fields,
				SessionId:      sessionID,
				StreamPartials: streamPartials,
			},
		},
	}

	if err := stream.Send(req); err != nil {
		return nil, fmt.Errorf("failed to send start request: %w", err)
	}

	// Start response handler
	go c.handleResponses(stream)

	return &FlowSession{
		SessionID: sessionID,
		stream:    stream,
	}, nil
}

// handleResponses handles incoming responses from the stream
func (c *Client) handleResponses(stream pb.FlowOrchestratorV1_ExecuteFlowClient) {
	for {
		resp, err := stream.Recv()
		if err == io.EOF {
			return
		}
		if err != nil {
			fmt.Printf("Stream error: %v\n", err)
			return
		}

		if err := c.handleResponse(resp); err != nil {
			fmt.Printf("Error handling response: %v\n", err)
		}
	}
}

// handleResponse handles a single response
func (c *Client) handleResponse(resp *pb.FlowResponse) error {
	switch msg := resp.Msg.(type) {
	case *pb.FlowResponse_Started:
		return c.handler.HandleFlowStarted(&FlowStarted{
			SessionID: msg.Started.SessionId,
			FlowName:  msg.Started.FlowName,
			StartedAt: msg.Started.StartedAt.AsTime(),
		})

	case *pb.FlowResponse_Partial:
		data := structToMap(msg.Partial.Data)
		return c.handler.HandlePartial(&FlowPartial{
			Data:        data,
			Stage:       msg.Partial.Stage,
			ContentType: msg.Partial.ContentType,
			Timestamp:   msg.Partial.Timestamp.AsTime(),
		})

	case *pb.FlowResponse_Output:
		data := structToMap(msg.Output.Data)
		return c.handler.HandleOutput(&FlowOutput{
			Data:         data,
			ActionsTaken: msg.Output.ActionsTaken,
			DurationMs:   msg.Output.DurationMs,
			CompletedAt:  msg.Output.CompletedAt.AsTime(),
		})

	case *pb.FlowResponse_Deferred:
		context := structToMap(msg.Deferred.Context)
		return c.handler.HandleDeferred(&FlowDeferred{
			ResumeToken: msg.Deferred.ResumeToken,
			Reason:      msg.Deferred.Reason,
			Context:     context,
			TTLSeconds:  msg.Deferred.TtlSeconds,
			DeferredAt:  msg.Deferred.DeferredAt.AsTime(),
		})

	case *pb.FlowResponse_Failed:
		context := structToMap(msg.Failed.Context)
		return c.handler.HandleFailed(&FlowFailed{
			ErrorCode:    msg.Failed.ErrorCode,
			ErrorMessage: msg.Failed.ErrorMessage,
			Stage:        msg.Failed.Stage,
			Context:      context,
			FailedAt:     msg.Failed.FailedAt.AsTime(),
		})

	case *pb.FlowResponse_Log:
		metadata := structToMap(msg.Log.Metadata)
		return c.handler.HandleLog(&FlowLog{
			Level:     msg.Log.Level,
			Message:   msg.Log.Message,
			Timestamp: msg.Log.Timestamp.AsTime(),
			Metadata:  metadata,
		})
	}

	return nil
}

// ListFlows lists available flows
func (c *Client) ListFlows(ctx context.Context, query string, tags []string) ([]*pb.FlowInfo, error) {
	resp, err := c.client.ListFlows(ctx, &pb.ListFlowsRequest{
		Query:           query,
		Tags:            tags,
		IncludeDisabled: false,
	})
	if err != nil {
		return nil, err
	}

	return resp.Flows, nil
}

// Close closes the client connection
func (c *Client) Close() error {
	return c.conn.Close()
}

// Helper function to convert protobuf Struct to map
func structToMap(s map[string]*structpb.Value) map[string]interface{} {
	if s == nil {
		return nil
	}

	result := make(map[string]interface{})
	for k, v := range s {
		result[k] = valueToInterface(v)
	}
	return result
}

func valueToInterface(v *structpb.Value) interface{} {
	if v == nil {
		return nil
	}

	switch v.Kind.(type) {
	case *structpb.Value_NullValue:
		return nil
	case *structpb.Value_BoolValue:
		return v.GetBoolValue()
	case *structpb.Value_NumberValue:
		return v.GetNumberValue()
	case *structpb.Value_StringValue:
		return v.GetStringValue()
	case *structpb.Value_ListValue:
		list := v.GetListValue()
		result := make([]interface{}, len(list.Values))
		for i, item := range list.Values {
			result[i] = valueToInterface(item)
		}
		return result
	case *structpb.Value_StructValue:
		return structToMap(v.GetStructValue().Fields)
	}

	return nil
}
