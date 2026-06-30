package com.utcp.ephemeral.types;

/**
 * Parameter definition for tool interfaces.
 * Maps to utcp.v1.Parameter protobuf message.
 */
public class Param {
    private final String name;
    private final ParamType type;
    private final String description;
    private final boolean required;
    private final Object defaultValue;
    private final ValidationRules validation;

    private Param(Builder builder) {
        this.name = builder.name;
        this.type = builder.type;
        this.description = builder.description;
        this.required = builder.required;
        this.defaultValue = builder.defaultValue;
        this.validation = builder.validation;
    }

    public static Builder builder(String name, ParamType type) {
        return new Builder(name, type);
    }

    public static class Builder {
        private final String name;
        private final ParamType type;
        private String description = "";
        private boolean required = false;
        private Object defaultValue = null;
        private ValidationRules validation = null;

        public Builder(String name, ParamType type) {
            this.name = name;
            this.type = type;
        }

        public Builder description(String description) {
            this.description = description;
            return this;
        }

        public Builder required(boolean required) {
            this.required = required;
            return this;
        }

        public Builder defaultValue(Object defaultValue) {
            this.defaultValue = defaultValue;
            return this;
        }

        public Builder validation(ValidationRules validation) {
            this.validation = validation;
            return this;
        }

        public Param build() {
            return new Param(this);
        }
    }

    // Getters
    public String getName() { return name; }
    public ParamType getType() { return type; }
    public String getDescription() { return description; }
    public boolean isRequired() { return required; }
    public Object getDefaultValue() { return defaultValue; }
    public ValidationRules getValidation() { return validation; }
}
