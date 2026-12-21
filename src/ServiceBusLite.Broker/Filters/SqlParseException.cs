namespace ServiceBusLite.Broker.Filters;

/// <summary>Thrown when a SQL filter or action uses malformed or unsupported syntax.</summary>
public sealed class SqlParseException : Exception
{
    /// <summary>Zero-based character offset where parsing failed, or -1 when unknown.</summary>
    public int Position { get; }

    public SqlParseException(string message, int position)
        : base(position >= 0 ? $"{message} (position {position})" : message)
        => Position = position;

    public SqlParseException(string message)
        : this(message, -1)
    {
    }
}
