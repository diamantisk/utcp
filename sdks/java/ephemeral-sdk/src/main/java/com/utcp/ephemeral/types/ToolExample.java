package com.utcp.ephemeral.types;

import java.util.Map;

/**
 * Example invocation for a tool.
 * Maps to utcp.v1.ToolExample protobuf message.
 */
public class ToolExample {
    private final String description;
    private final Map<String, Object> input;
    private final Map<String, Object> output;

    public ToolExample(String description, Map<String, Object> input, Map<String, Object> output) {
        this.description = description;
        this.input = input;
        this.output = output;
    }

    // Getters
    public String getDescription() { return description; }
    public Map<String, Object> getInput() { return input; }
    public Map<String, Object> getOutput() { return output; }
}
