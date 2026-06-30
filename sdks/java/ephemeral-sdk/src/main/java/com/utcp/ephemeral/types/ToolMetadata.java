package com.utcp.ephemeral.types;

import java.util.ArrayList;
import java.util.List;

/**
 * Tool metadata for enhanced discovery.
 * Maps to utcp.v1.ToolMetadataV2 protobuf message.
 */
public class ToolMetadata {
    private final List<String> categories;
    private final List<String> keywords;
    private final List<String> useCases;

    private ToolMetadata(Builder builder) {
        this.categories = builder.categories;
        this.keywords = builder.keywords;
        this.useCases = builder.useCases;
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private List<String> categories = new ArrayList<>();
        private List<String> keywords = new ArrayList<>();
        private List<String> useCases = new ArrayList<>();

        public Builder addCategory(String category) {
            this.categories.add(category);
            return this;
        }

        public Builder addKeyword(String keyword) {
            this.keywords.add(keyword);
            return this;
        }

        public Builder addUseCase(String useCase) {
            this.useCases.add(useCase);
            return this;
        }

        public ToolMetadata build() {
            return new ToolMetadata(this);
        }
    }

    // Getters
    public List<String> getCategories() { return categories; }
    public List<String> getKeywords() { return keywords; }
    public List<String> getUseCases() { return useCases; }
}
