package com.utcp.ephemeral.types;

/**
 * Parameter types supported by UTCP tools.
 * Maps to utcp.v1.ParameterType protobuf enum.
 */
public enum ParamType {
    STRING,
    INTEGER,
    FLOAT,
    BOOLEAN,
    ARRAY,
    OBJECT;

    /**
     * Convert to protobuf enum value.
     */
    public String toProtoString() {
        return this.name();
    }

    /**
     * Parse from protobuf enum value.
     */
    public static ParamType fromProtoString(String protoType) {
        return ParamType.valueOf(protoType.toUpperCase());
    }
}
