using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

internal sealed class RuleDraft(RuleDefinition rule, bool create)
{
    public readonly bool Create = create;
    public string Name = create ? "" : rule.Name;
    public string Kind = rule.Correlation is null ? "SQL" : "Correlation";
    public string Filter = rule.SqlFilter ?? "";
    public string Action = rule.SqlAction ?? "";
    public readonly Dictionary<string, string?> Fields = FieldsOf(rule.Correlation);
    public readonly List<MessageDraft.Property> Properties = rule.Correlation?.ApplicationProperties?
        .Select(pair => new MessageDraft.Property(pair.Key, pair.Value.Type, pair.Value.Value)).ToList() ?? [];

    public static Dictionary<string, string?> FieldsOf(CorrelationCriteria? c) => new()
    {
        ["Correlation ID"] = c?.CorrelationId,
        ["Content type"] = c?.ContentType,
        ["Subject"] = c?.Subject,
        ["Message ID"] = c?.MessageId,
        ["Reply to"] = c?.ReplyTo,
        ["Reply-to session ID"] = c?.ReplyToSessionId,
        ["Session ID"] = c?.SessionId,
        ["To"] = c?.To
    };

    public RuleDefinition Definition()
    {
        if (Kind == "SQL")
        {
            return new(Name, Filter, Action.Length == 0 ? null : Action);
        }

        var properties = new Dictionary<string, PropertyValue>();
        foreach (var p in Properties)
        {
            if (string.IsNullOrWhiteSpace(p.Name) || !properties.TryAdd(p.Name, new(p.Type, p.Value ?? "")))
            {
                throw new FormatException("Enter a unique name for each application property.");
            }
        }

        return new(Name, Correlation: new(Fields["Correlation ID"], Fields["Content type"], Fields["Subject"],
            Fields["Message ID"], Fields["Reply to"], Fields["Reply-to session ID"], Fields["Session ID"],
            Fields["To"], properties));
    }
}
