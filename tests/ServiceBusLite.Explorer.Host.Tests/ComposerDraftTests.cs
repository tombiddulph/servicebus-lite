using System.Text;
using System.Text.Json;
using ServiceBusLite.Explorer;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Explorer.Host.Tests;

public sealed class ComposerDraftTests
{
    private static readonly EntityId Orders = new(EntityKind.Queue, "orders", Guid.NewGuid());
    private static readonly EntityId Sessions = new(EntityKind.Queue, "sessions", Guid.NewGuid());
    private static readonly EntityId Topic = new(EntityKind.Topic, "events", Guid.NewGuid());
    private static readonly DateTimeOffset Now = new(2026, 12, 26, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Copy_populates_session_ids_and_prepare_expands_batch_placeholders()
    {
        var source = new MessageDetail(
            new MessageSummary(new MessageKey(Orders, Subqueue.Main, 1), DeliveryState.Active, Now, 1, 4,
                MessageId: "source"),
            "body"u8.ToArray(),
            new Dictionary<string, PropertyValue>
            {
                ["group-id"] = new("string", "session-1"),
                ["reply-to-group-id"] = new("string", "reply-1")
            },
            new Dictionary<string, PropertyValue>(),
            new Dictionary<string, PropertyValue>());

        var draft = new MessageDraft(source)
        {
            Substitute = true,
            SessionId = "session-{{counter}}",
            ReplyToSessionId = "reply-{{counter}}"
        };
        Assert.Equal("session-1", new MessageDraft(source).SessionId);
        Assert.Equal("reply-1", new MessageDraft(source).ReplyToSessionId);
        var first = draft.Prepare(Sessions, Now, counter: 1, requiresSession: true);
        var second = draft.Prepare(Sessions, Now, counter: 2, requiresSession: true);
        Assert.Equal("session-1", first.SessionId);
        Assert.Equal("reply-1", first.ReplyToSessionId);
        Assert.Equal("session-2", second.SessionId);
        Assert.Equal("reply-2", second.ReplyToSessionId);
    }

    [Fact]
    public void Prepare_requires_a_session_for_a_session_enabled_queue_and_bounds_ids()
    {
        var draft = new MessageDraft(null) { Body = "body" };
        var missing = Assert.Throws<FormatException>(() =>
            draft.Prepare(Sessions, Now, requiresSession: true));
        Assert.Equal("Enter a session ID for this session-enabled queue.", missing.Message);

        Assert.Equal(Sessions, draft.Prepare(Sessions, Now).Destination);
        Assert.Equal(Topic, draft.Prepare(Topic, Now).Destination);

        foreach (var invalid in new[] { " ", new string('x', MessageDraft.MaxSessionIdLength + 1) })
        {
            draft.SessionId = invalid;
            var sessionError = Assert.Throws<FormatException>(() => draft.Prepare(Orders, Now));
            Assert.StartsWith("Session ID must contain", sessionError.Message, StringComparison.Ordinal);
        }

        draft.SessionId = "{{counter}}" + new string('x', MessageDraft.MaxSessionIdLength);
        draft.Substitute = true;
        Assert.Throws<FormatException>(() => draft.Prepare(Sessions, Now, requiresSession: true));
        draft.SessionId = new string('x', MessageDraft.MaxSessionIdLength);
        draft.ReplyToSessionId = new string('x', MessageDraft.MaxSessionIdLength + 1);
        Assert.Throws<FormatException>(() => draft.Prepare(Sessions, Now, requiresSession: true));
        draft.ReplyToSessionId = new string('x', MessageDraft.MaxSessionIdLength);
        var prepared = draft.Prepare(Sessions, Now, requiresSession: true);
        Assert.Equal(new string('x', MessageDraft.MaxSessionIdLength), prepared.SessionId);
        Assert.Equal(new string('x', MessageDraft.MaxSessionIdLength), prepared.ReplyToSessionId);
    }

    [Fact]
    public void Template_round_trips_session_ids_and_rejects_oversized_values()
    {
        var draft = new MessageDraft(null)
        {
            Body = "body",
            SessionId = "session-{{counter}}",
            ReplyToSessionId = "reply-session",
            Substitute = true
        };
        var bytes = MessageTemplate.Export(draft, draft.Prepare(Sessions, Now, requiresSession: true));
        using (var document = JsonDocument.Parse(bytes))
        {
            var root = document.RootElement;
            Assert.Equal("session-{{counter}}", root.GetProperty("SessionId").GetString());
            Assert.Equal("reply-session", root.GetProperty("ReplyToSessionId").GetString());
        }

        var imported = MessageTemplate.Import(bytes, Sessions);
        Assert.Equal("session-{{counter}}", imported.SessionId);
        Assert.Equal("reply-session", imported.ReplyToSessionId);
        Assert.Equal("session-1", imported.Prepare(Sessions, Now, requiresSession: true).SessionId);

        const string legacy = """
            {"Version":1,"DestinationKind":"Queue","DestinationName":"orders","Format":"Text","Body":"test",
             "ApplicationProperties":{}}
            """;
        var legacyDraft = MessageTemplate.Import(Encoding.UTF8.GetBytes(legacy), Orders);
        Assert.Null(legacyDraft.SessionId);
        Assert.Null(legacyDraft.ReplyToSessionId);

        var oversized = legacy.Replace("\"Body\":\"test\",",
            $"\"Body\":\"test\",\"SessionId\":\"{new string('x', MessageDraft.MaxSessionIdLength + 1)}\",");
        Assert.Throws<FormatException>(() => MessageTemplate.Import(Encoding.UTF8.GetBytes(oversized), Orders));
    }
}
