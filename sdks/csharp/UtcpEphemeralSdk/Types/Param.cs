namespace UtcpEphemeralSdk.Types;

/// <summary>
/// Parameter definition for tool interfaces.
/// Maps to utcp.v1.Parameter protobuf message.
/// </summary>
public class Param
{
    public string Name { get; }
    public ParamType Type { get; }
    public string Description { get; set; } = "";
    public bool Required { get; set; }
    public object? DefaultValue { get; set; }
    public ValidationRules? Validation { get; set; }

    public Param(string name, ParamType type)
    {
        Name = name;
        Type = type;
    }

    public static ParamBuilder Builder(string name, ParamType type) => new ParamBuilder(name, type);
}

public class ParamBuilder
{
    private readonly Param _param;

    public ParamBuilder(string name, ParamType type)
    {
        _param = new Param(name, type);
    }

    public ParamBuilder Description(string description)
    {
        _param.Description = description;
        return this;
    }

    public ParamBuilder Required(bool required = true)
    {
        _param.Required = required;
        return this;
    }

    public ParamBuilder DefaultValue(object defaultValue)
    {
        _param.DefaultValue = defaultValue;
        return this;
    }

    public ParamBuilder Validation(ValidationRules validation)
    {
        _param.Validation = validation;
        return this;
    }

    public Param Build() => _param;
}
