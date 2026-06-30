import 'param_type.dart';
import 'validation_rules.dart';

/// Parameter definition for tool interfaces.
/// Maps to utcp.v1.Parameter protobuf message.
class Param {
  final String name;
  final ParamType type;
  final String description;
  final bool required;
  final Object? defaultValue;
  final ValidationRules? validation;

  Param({
    required this.name,
    required this.type,
    this.description = '',
    this.required = false,
    this.defaultValue,
    this.validation,
  });
}

/// Builder for Param.
class ParamBuilder {
  final String _name;
  final ParamType _type;
  String _description = '';
  bool _required = false;
  Object? _defaultValue;
  ValidationRules? _validation;

  ParamBuilder(this._name, this._type);

  ParamBuilder description(String description) {
    _description = description;
    return this;
  }

  ParamBuilder setRequired([bool required = true]) {
    _required = required;
    return this;
  }

  ParamBuilder defaultValue(Object defaultValue) {
    _defaultValue = defaultValue;
    return this;
  }

  ParamBuilder validation(ValidationRules validation) {
    _validation = validation;
    return this;
  }

  Param build() {
    return Param(
      name: _name,
      type: _type,
      description: _description,
      required: _required,
      defaultValue: _defaultValue,
      validation: _validation,
    );
  }
}
