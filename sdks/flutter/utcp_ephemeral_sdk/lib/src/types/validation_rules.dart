/// Validation rules for tool parameters.
/// Maps to utcp.v1.Constraint protobuf message.
class ValidationRules {
  final double? min;
  final double? max;
  final int? minLength;
  final int? maxLength;
  final String? pattern;
  final List<String>? enumValues;

  ValidationRules({
    this.min,
    this.max,
    this.minLength,
    this.maxLength,
    this.pattern,
    this.enumValues,
  });
}

/// Builder for ValidationRules.
class ValidationRulesBuilder {
  double? _min;
  double? _max;
  int? _minLength;
  int? _maxLength;
  String? _pattern;
  List<String>? _enumValues;

  ValidationRulesBuilder min(double min) {
    _min = min;
    return this;
  }

  ValidationRulesBuilder max(double max) {
    _max = max;
    return this;
  }

  ValidationRulesBuilder minLength(int minLength) {
    _minLength = minLength;
    return this;
  }

  ValidationRulesBuilder maxLength(int maxLength) {
    _maxLength = maxLength;
    return this;
  }

  ValidationRulesBuilder pattern(String pattern) {
    _pattern = pattern;
    return this;
  }

  ValidationRulesBuilder enumValues(List<String> enumValues) {
    _enumValues = enumValues;
    return this;
  }

  ValidationRules build() {
    return ValidationRules(
      min: _min,
      max: _max,
      minLength: _minLength,
      maxLength: _maxLength,
      pattern: _pattern,
      enumValues: _enumValues,
    );
  }
}
