namespace UtcpEphemeralSdk.Types;

/// <summary>
/// Validation rules for tool parameters.
/// Maps to utcp.v1.Constraint protobuf message.
/// </summary>
public class ValidationRules
{
    public double? Min { get; set; }
    public double? Max { get; set; }
    public int? MinLength { get; set; }
    public int? MaxLength { get; set; }
    public string? Pattern { get; set; }
    public List<string>? EnumValues { get; set; }

    public static ValidationRulesBuilder Builder() => new ValidationRulesBuilder();
}

public class ValidationRulesBuilder
{
    private readonly ValidationRules _rules = new();

    public ValidationRulesBuilder Min(double min)
    {
        _rules.Min = min;
        return this;
    }

    public ValidationRulesBuilder Max(double max)
    {
        _rules.Max = max;
        return this;
    }

    public ValidationRulesBuilder MinLength(int minLength)
    {
        _rules.MinLength = minLength;
        return this;
    }

    public ValidationRulesBuilder MaxLength(int maxLength)
    {
        _rules.MaxLength = maxLength;
        return this;
    }

    public ValidationRulesBuilder Pattern(string pattern)
    {
        _rules.Pattern = pattern;
        return this;
    }

    public ValidationRulesBuilder EnumValues(params string[] enumValues)
    {
        _rules.EnumValues = enumValues.ToList();
        return this;
    }

    public ValidationRules Build() => _rules;
}
