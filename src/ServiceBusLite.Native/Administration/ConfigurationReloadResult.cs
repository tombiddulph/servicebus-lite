namespace ServiceBusLite.Administration;

/// <summary>Outcome of reconciling a Config.json file into a live broker.</summary>
public sealed record ConfigurationReloadResult(
    bool Applied,
    IReadOnlyList<string> Added,
    IReadOnlyList<string> Updated,
    IReadOnlyList<string> Removed,
    IReadOnlyList<string> Retained,
    IReadOnlyList<string> Warnings)
{
    public string Summary
    {
        get
        {
            if (!Applied)
            {
                return "Config.json reload was not applied.";
            }

            var parts = new List<string>(4);
            AddPart(parts, "added", Added);
            AddPart(parts, "updated", Updated);
            AddPart(parts, "removed", Removed);
            AddPart(parts, "retained", Retained);
            return parts.Count == 0
                ? "Config.json reloaded: no topology changes."
                : $"Config.json reloaded: {string.Join("; ", parts)}.";
        }
    }

    private static void AddPart(List<string> parts, string label, IReadOnlyList<string> names)
    {
        if (names.Count == 0)
        {
            return;
        }

        const int limit = 12;
        var shown = names.Count <= limit
            ? string.Join(", ", names)
            : $"{string.Join(", ", names.Take(limit))}, … ({names.Count - limit} more)";
        parts.Add($"{label} {names.Count} [{shown}]");
    }
}
