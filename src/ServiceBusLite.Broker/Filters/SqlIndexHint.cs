namespace ServiceBusLite.Broker.Filters;

internal enum SqlIndexKind : byte
{
    None,
    AlwaysTrue,
    AlwaysFalse,
    SystemStringEquals,
    UserStringEquals,
    UserInt64Equals,
    UserBoolEquals,
}

internal readonly record struct SqlIndexHint(
    SqlIndexKind Kind,
    string? PropertyName,
    string? StringValue,
    long Int64Value,
    bool BoolValue,
    bool NeedsFullCheck)
{
    public static SqlIndexHint AlwaysTrue => new(SqlIndexKind.AlwaysTrue, null, null, 0, false, false);
    public static SqlIndexHint AlwaysFalse => new(SqlIndexKind.AlwaysFalse, null, null, 0, false, false);
}
