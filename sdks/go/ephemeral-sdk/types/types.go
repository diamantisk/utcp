package types

// ToolInterface defines a tool's interface
type ToolInterface struct {
	Description  string      `json:"description"`
	InputParams  []Param     `json:"input_params"`
	OutputParams []Param     `json:"output_params"`
	Examples     []Example   `json:"examples,omitempty"`
	Tags         []string    `json:"tags,omitempty"`
	Metadata     interface{} `json:"metadata,omitempty"`
}

// Param defines a parameter
type Param struct {
	Name        string      `json:"name"`
	Type        string      `json:"type"` // "string", "integer", "number", "boolean", "array", "object"
	Description string      `json:"description,omitempty"`
	Required    bool        `json:"required,omitempty"`
	Default     interface{} `json:"default,omitempty"`
}

// Example defines a tool usage example
type Example struct {
	Description string                 `json:"description"`
	Input       map[string]interface{} `json:"input"`
	Output      map[string]interface{} `json:"output"`
}

// NewToolInterface creates a new tool interface
func NewToolInterface(description string) *ToolInterface {
	return &ToolInterface{
		Description:  description,
		InputParams:  []Param{},
		OutputParams: []Param{},
		Tags:         []string{},
	}
}

// AddInputParam adds an input parameter
func (t *ToolInterface) AddInputParam(name, paramType, description string, required bool) *ToolInterface {
	t.InputParams = append(t.InputParams, Param{
		Name:        name,
		Type:        paramType,
		Description: description,
		Required:    required,
	})
	return t
}

// AddOutputParam adds an output parameter
func (t *ToolInterface) AddOutputParam(name, paramType, description string) *ToolInterface {
	t.OutputParams = append(t.OutputParams, Param{
		Name:        name,
		Type:        paramType,
		Description: description,
	})
	return t
}

// AddTag adds a tag
func (t *ToolInterface) AddTag(tag string) *ToolInterface {
	t.Tags = append(t.Tags, tag)
	return t
}
