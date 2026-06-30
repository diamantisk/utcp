namespace UtcpEphemeralSdk.Types;

/// <summary>
/// Tool interface definition.
/// Maps to utcp.v1.ToolInterface protobuf message.
/// </summary>
public class ToolInterface
{
    public string Description { get; }
    public List<Param> InputParams { get; } = new();
    public List<Param> OutputParams { get; } = new();
    public List<ToolExample> Examples { get; } = new();
    public List<string> Tags { get; } = new();
    public ToolMetadata? Metadata { get; set; }

    public ToolInterface(string description)
    {
        Description = description;
    }

    public static ToolInterfaceBuilder Builder(string description) => new ToolInterfaceBuilder(description);
}

public class ToolInterfaceBuilder
{
    private readonly ToolInterface _interface;

    public ToolInterfaceBuilder(string description)
    {
        _interface = new ToolInterface(description);
    }

    public ToolInterfaceBuilder AddInputParam(Param param)
    {
        _interface.InputParams.Add(param);
        return this;
    }

    public ToolInterfaceBuilder AddOutputParam(Param param)
    {
        _interface.OutputParams.Add(param);
        return this;
    }

    public ToolInterfaceBuilder AddExample(ToolExample example)
    {
        _interface.Examples.Add(example);
        return this;
    }

    public ToolInterfaceBuilder AddTag(string tag)
    {
        _interface.Tags.Add(tag);
        return this;
    }

    public ToolInterfaceBuilder Metadata(ToolMetadata metadata)
    {
        _interface.Metadata = metadata;
        return this;
    }

    public ToolInterface Build() => _interface;
}

/// <summary>
/// Tool metadata for enhanced discovery.
/// Maps to utcp.v1.ToolMetadataV2 protobuf message.
/// </summary>
public class ToolMetadata
{
    public List<string> Categories { get; } = new();
    public List<string> Keywords { get; } = new();
    public List<string> UseCases { get; } = new();

    public static ToolMetadataBuilder Builder() => new ToolMetadataBuilder();
}

public class ToolMetadataBuilder
{
    private readonly ToolMetadata _metadata = new();

    public ToolMetadataBuilder AddCategory(string category)
    {
        _metadata.Categories.Add(category);
        return this;
    }

    public ToolMetadataBuilder AddKeyword(string keyword)
    {
        _metadata.Keywords.Add(keyword);
        return this;
    }

    public ToolMetadataBuilder AddUseCase(string useCase)
    {
        _metadata.UseCases.Add(useCase);
        return this;
    }

    public ToolMetadata Build() => _metadata;
}

/// <summary>
/// Example invocation for a tool.
/// Maps to utcp.v1.ToolExample protobuf message.
/// </summary>
public class ToolExample
{
    public string Description { get; }
    public Dictionary<string, object> Input { get; }
    public Dictionary<string, object> Output { get; }

    public ToolExample(string description, Dictionary<string, object> input, Dictionary<string, object> output)
    {
        Description = description;
        Input = input;
        Output = output;
    }
}
