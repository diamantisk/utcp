import 'param.dart';

/// Tool interface definition.
/// Maps to utcp.v1.ToolInterface protobuf message.
class ToolInterface {
  final String description;
  final List<Param> inputParams;
  final List<Param> outputParams;
  final List<ToolExample> examples;
  final List<String> tags;
  final ToolMetadata? metadata;

  ToolInterface({
    required this.description,
    this.inputParams = const [],
    this.outputParams = const [],
    this.examples = const [],
    this.tags = const [],
    this.metadata,
  });
}

/// Builder for ToolInterface.
class ToolInterfaceBuilder {
  final String _description;
  final List<Param> _inputParams = [];
  final List<Param> _outputParams = [];
  final List<ToolExample> _examples = [];
  final List<String> _tags = [];
  ToolMetadata? _metadata;

  ToolInterfaceBuilder(this._description);

  ToolInterfaceBuilder addInputParam(Param param) {
    _inputParams.add(param);
    return this;
  }

  ToolInterfaceBuilder addOutputParam(Param param) {
    _outputParams.add(param);
    return this;
  }

  ToolInterfaceBuilder addExample(ToolExample example) {
    _examples.add(example);
    return this;
  }

  ToolInterfaceBuilder addTag(String tag) {
    _tags.add(tag);
    return this;
  }

  ToolInterfaceBuilder metadata(ToolMetadata metadata) {
    _metadata = metadata;
    return this;
  }

  ToolInterface build() {
    return ToolInterface(
      description: _description,
      inputParams: _inputParams,
      outputParams: _outputParams,
      examples: _examples,
      tags: _tags,
      metadata: _metadata,
    );
  }
}

/// Tool metadata for enhanced discovery.
/// Maps to utcp.v1.ToolMetadataV2 protobuf message.
class ToolMetadata {
  final List<String> categories;
  final List<String> keywords;
  final List<String> useCases;

  ToolMetadata({
    this.categories = const [],
    this.keywords = const [],
    this.useCases = const [],
  });
}

/// Builder for ToolMetadata.
class ToolMetadataBuilder {
  final List<String> _categories = [];
  final List<String> _keywords = [];
  final List<String> _useCases = [];

  ToolMetadataBuilder addCategory(String category) {
    _categories.add(category);
    return this;
  }

  ToolMetadataBuilder addKeyword(String keyword) {
    _keywords.add(keyword);
    return this;
  }

  ToolMetadataBuilder addUseCase(String useCase) {
    _useCases.add(useCase);
    return this;
  }

  ToolMetadata build() {
    return ToolMetadata(
      categories: _categories,
      keywords: _keywords,
      useCases: _useCases,
    );
  }
}

/// Example invocation for a tool.
/// Maps to utcp.v1.ToolExample protobuf message.
class ToolExample {
  final String description;
  final Map<String, Object> input;
  final Map<String, Object> output;

  ToolExample({
    required this.description,
    required this.input,
    required this.output,
  });
}
