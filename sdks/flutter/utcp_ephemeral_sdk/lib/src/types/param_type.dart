/// Parameter types supported by UTCP tools.
/// Maps to utcp.v1.ParameterType protobuf enum.
enum ParamType {
  string,
  integer,
  float,
  boolean,
  array,
  object;

  /// Convert to protobuf enum string.
  String toProtoString() {
    return name.toUpperCase();
  }

  /// Parse from protobuf enum string.
  static ParamType fromProtoString(String protoType) {
    return ParamType.values.firstWhere(
      (type) => type.name.toUpperCase() == protoType.toUpperCase(),
    );
  }
}
