package com.utcp.ephemeral.types;

import java.util.List;

/**
 * Validation rules for tool parameters.
 * Maps to utcp.v1.Constraint protobuf message.
 */
public class ValidationRules {
    private Double min;
    private Double max;
    private Integer minLength;
    private Integer maxLength;
    private String pattern;
    private List<String> enumValues;

    public ValidationRules() {}

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private final ValidationRules rules = new ValidationRules();

        public Builder min(double min) {
            rules.min = min;
            return this;
        }

        public Builder max(double max) {
            rules.max = max;
            return this;
        }

        public Builder minLength(int minLength) {
            rules.minLength = minLength;
            return this;
        }

        public Builder maxLength(int maxLength) {
            rules.maxLength = maxLength;
            return this;
        }

        public Builder pattern(String pattern) {
            rules.pattern = pattern;
            return this;
        }

        public Builder enumValues(List<String> enumValues) {
            rules.enumValues = enumValues;
            return this;
        }

        public ValidationRules build() {
            return rules;
        }
    }

    // Getters
    public Double getMin() { return min; }
    public Double getMax() { return max; }
    public Integer getMinLength() { return minLength; }
    public Integer getMaxLength() { return maxLength; }
    public String getPattern() { return pattern; }
    public List<String> getEnumValues() { return enumValues; }
}
