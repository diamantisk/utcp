package com.utcp.ephemeral.types;

import java.util.ArrayList;
import java.util.List;

/**
 * Tool interface definition.
 * Maps to utcp.v1.ToolInterface protobuf message.
 */
public class ToolInterface {
    private final String description;
    private final List<Param> inputParams;
    private final List<Param> outputParams;
    private final List<ToolExample> examples;
    private final List<String> tags;
    private final ToolMetadata metadata;

    private ToolInterface(Builder builder) {
        this.description = builder.description;
        this.inputParams = builder.inputParams;
        this.outputParams = builder.outputParams;
        this.examples = builder.examples;
        this.tags = builder.tags;
        this.metadata = builder.metadata;
    }

    public static Builder builder(String description) {
        return new Builder(description);
    }

    public static class Builder {
        private final String description;
        private List<Param> inputParams = new ArrayList<>();
        private List<Param> outputParams = new ArrayList<>();
        private List<ToolExample> examples = new ArrayList<>();
        private List<String> tags = new ArrayList<>();
        private ToolMetadata metadata = null;

        public Builder(String description) {
            this.description = description;
        }

        public Builder addInputParam(Param param) {
            this.inputParams.add(param);
            return this;
        }

        public Builder addOutputParam(Param param) {
            this.outputParams.add(param);
            return this;
        }

        public Builder addExample(ToolExample example) {
            this.examples.add(example);
            return this;
        }

        public Builder addTag(String tag) {
            this.tags.add(tag);
            return this;
        }

        public Builder metadata(ToolMetadata metadata) {
            this.metadata = metadata;
            return this;
        }

        public ToolInterface build() {
            return new ToolInterface(this);
        }
    }

    // Getters
    public String getDescription() { return description; }
    public List<Param> getInputParams() { return inputParams; }
    public List<Param> getOutputParams() { return outputParams; }
    public List<ToolExample> getExamples() { return examples; }
    public List<String> getTags() { return tags; }
    public ToolMetadata getMetadata() { return metadata; }
}
