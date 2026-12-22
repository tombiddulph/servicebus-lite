namespace ServiceBusLite.Broker.Configuration;

public enum MessagingStatus
{
    Active,
    Disabled,
    SendDisabled,
    ReceiveDisabled
}

public static class MessagingStatusParser
{
    public static MessagingStatus ParseQueue(string? value) => value?.Trim().ToUpperInvariant() switch
    {
        "ACTIVE" => MessagingStatus.Active,
        "DISABLED" => MessagingStatus.Disabled,
        "SENDDISABLED" => MessagingStatus.SendDisabled,
        "RECEIVEDISABLED" => MessagingStatus.ReceiveDisabled,
        _ => throw new FormatException("Unsupported messaging status.")
    };

    public static MessagingStatus ParseTopic(string? value) => ParseQueue(value) switch
    {
        MessagingStatus.ReceiveDisabled =>
            throw new FormatException("Messaging status 'ReceiveDisabled' is not supported for topics."),
        var status => status
    };

    public static MessagingStatus ParseSubscription(string? value) => ParseQueue(value) switch
    {
        MessagingStatus.SendDisabled =>
            throw new FormatException("Messaging status 'SendDisabled' is not supported for subscriptions."),
        var status => status
    };

}
