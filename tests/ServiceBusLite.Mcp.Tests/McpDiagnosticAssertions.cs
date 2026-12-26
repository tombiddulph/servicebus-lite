using System.Text;
using System.Text.Json;
using ModelContextProtocol;
using ModelContextProtocol.Protocol;
using ServiceBusLite.Management;
using Xunit;

namespace ServiceBusLite.Mcp.Tests;

internal static class McpDiagnostics
{
    public static readonly string[] DiagnosticToolNames =
    [
        "get_activity",
        "get_entity",
        "get_message_counts",
        "get_metrics",
        "get_missing_entities",
        "get_namespace",
        "inspect_dead_letter_attempts",
        "inspect_dead_letters",
        "list_entities",
        "list_waiting_entities",
        "peek_messages",
        "preview_routing",
        "search_messages",
        "trace_message"
    ];

    private static readonly string[] EntityKinds = ["Queue", "Topic", "Subscription"];

    public static readonly string[] MutationToolNames =
    [
        "send_message",
        "cancel_scheduled",
        "redrive_message",
        "remove_messages",
        "preview_removal",
        "preview_redrive",
        "redrive_batch",
        "set_activity_capture",
        "clear_activity_history",
        "set_body_capture",
        "create_entity",
        "update_entity",
        "delete_entity",
        "create_rule",
        "update_rule",
        "delete_rule",
        "simulate_rule",
        "receive",
        "receive_deferred",
        "settle"
    ];

    public static JsonElement AssertSuccess(CallToolResult result)
    {
        Assert.False(result.IsError == true, McpTestProtocol.Text(result));
        var text = McpTestProtocol.Text(result);
        Assert.False(string.IsNullOrWhiteSpace(text));
        Assert.NotNull(result.StructuredContent);
        var structured = result.StructuredContent!.Value;
        Assert.Equal(JsonValueKind.Object, structured.ValueKind);
        JsonElement root;
        if (string.Equals(text, "See structuredContent for the result.", StringComparison.Ordinal))
        {
            // The host uses the brief text shape when the duplicate JSON text would exceed its response bound.
            root = structured.Clone();
        }
        else
        {
            using var document = JsonDocument.Parse(text);
            root = document.RootElement.Clone();
            Assert.True(JsonElement.DeepEquals(root, structured),
                "Structured content and text content must match.");
        }

        AssertCamelCase(root);
        return root;
    }

    public static int SerializedLength(CallToolResult result) =>
        JsonSerializer.SerializeToUtf8Bytes(result,
            McpJsonUtilities.DefaultOptions.GetTypeInfo<CallToolResult>()).Length;

    public static string AssertSafeError(CallToolResult result, params string[] secrets)
    {
        Assert.True(result.IsError == true);
        var text = McpTestProtocol.Text(result);
        Assert.False(string.IsNullOrWhiteSpace(text));
        AssertSafeText(text, secrets);
        if (result.StructuredContent is { } structured)
        {
            AssertSafeText(structured.GetRawText(), secrets);
        }

        return text;
    }

    public static void AssertSafeText(string text, params string[] secrets)
    {
        foreach (var secret in secrets.Where(static value => !string.IsNullOrEmpty(value)))
        {
            Assert.DoesNotContain(secret, text, StringComparison.Ordinal);
        }

        Assert.DoesNotContain("Exception", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("   at ", text, StringComparison.Ordinal);
        Assert.DoesNotContain("management-v1", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("SharedAccessKey", text, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(McpSentinels.SharedAccessKey, text, StringComparison.Ordinal);
        Assert.DoesNotContain(SentinelBody(), text, StringComparison.Ordinal);
        Assert.DoesNotContain(SentinelDescription(), text, StringComparison.Ordinal);
        Assert.DoesNotContain(McpSentinels.PropertyName, text, StringComparison.Ordinal);
        Assert.DoesNotContain(McpSentinels.PropertyValue, text, StringComparison.Ordinal);
    }

    public static void AssertNoPrivateData(CallToolResult result, DiagnosticFixture fixture,
        params string[] extraSecrets)
    {
        var secrets = PrivateSecrets(fixture, extraSecrets);
        AssertSafeText(McpTestProtocol.Text(result), secrets);
        if (result.StructuredContent is { } structured)
        {
            AssertSafeText(structured.GetRawText(), secrets);
        }
    }

    public static void AssertCleanLogs(McpHost host, DiagnosticFixture fixture, params string[] extraSecrets)
    {
        var secrets = PrivateSecrets(fixture, extraSecrets);
        AssertSafeText(host.StandardError, secrets);
    }

    public static string[] PrivateSecrets(DiagnosticFixture fixture, params string[] extraSecrets)
    {
        var secrets = new List<string>
        {
            SentinelBody(),
            SentinelDescription(),
            McpSentinels.PropertyName,
            McpSentinels.PropertyValue,
            fixture.Capability,
            fixture.ConnectionString,
            "SharedAccessKey",
            McpSentinels.SharedAccessKey,
            "UseDevelopmentEmulator"
        };
        if (fixture.LockToken is { Length: > 0 } lockToken)
        {
            secrets.Add(lockToken);
        }

        if (fixture.DatabasePath is { Length: > 0 } databasePath)
        {
            secrets.Add(databasePath);
            secrets.Add(System.IO.Path.GetFileName(databasePath));
        }

        secrets.AddRange(extraSecrets.Where(static value => !string.IsNullOrEmpty(value)));
        return [.. secrets];
    }

    public static JsonElement Items(JsonElement root)
    {
        Assert.True(root.TryGetProperty("items", out var items), "Result must contain items.");
        Assert.Equal(JsonValueKind.Array, items.ValueKind);
        return items;
    }

    public static string? NextCursor(JsonElement root)
    {
        Assert.True(root.TryGetProperty("nextCursor", out var cursor), "Result must contain nextCursor.");
        return cursor.ValueKind switch
        {
            JsonValueKind.Null => null,
            JsonValueKind.String => cursor.GetString(),
            _ => throw new Xunit.Sdk.XunitException("nextCursor must be a string or null.")
        };
    }

    public static long SequenceNumber(JsonElement item)
    {
        Assert.True(TryFindProperty(item, "sequenceNumber", out var sequence),
            "Message summary must expose sequenceNumber.");
        Assert.Equal(JsonValueKind.String, sequence.ValueKind);
        var text = sequence.GetString();
        Assert.False(string.IsNullOrWhiteSpace(text));
        Assert.True(long.TryParse(text, System.Globalization.NumberStyles.None,
            System.Globalization.CultureInfo.InvariantCulture, out var value));
        return value;
    }

    public static string? StringProperty(JsonElement item, string name)
    {
        if (!TryFindProperty(item, name, out var value) || value.ValueKind == JsonValueKind.Null)
        {
            return null;
        }

        return value.ValueKind == JsonValueKind.String ? value.GetString() : value.GetRawText();
    }

    public static long LongProperty(JsonElement item, string name)
    {
        Assert.True(TryFindProperty(item, name, out var value), $"Result must contain {name}.");
        return value.ValueKind switch
        {
            JsonValueKind.Number when value.TryGetInt64(out var number) => number,
            JsonValueKind.String when long.TryParse(value.GetString(),
                System.Globalization.NumberStyles.AllowLeadingSign,
                System.Globalization.CultureInfo.InvariantCulture, out var number) => number,
            _ => throw new Xunit.Sdk.XunitException($"{name} must be a 64-bit integer.")
        };
    }

    public static int? IntProperty(JsonElement item, string name)
    {
        if (!TryFindProperty(item, name, out var value) || value.ValueKind == JsonValueKind.Null)
        {
            return null;
        }

        return value.ValueKind switch
        {
            JsonValueKind.Number when value.TryGetInt32(out var number) => number,
            JsonValueKind.String when int.TryParse(value.GetString(), out var number) => number,
            _ => throw new Xunit.Sdk.XunitException($"{name} must be a number.")
        };
    }

    public static JsonElement? Property(JsonElement item, string name) =>
        TryFindProperty(item, name, out var value) ? value.Clone() : null;

    public static bool TryFindProperty(JsonElement element, string name, out JsonElement value)
    {
        if (element.ValueKind == JsonValueKind.Object)
        {
            if (element.TryGetProperty(name, out value))
            {
                return true;
            }

            foreach (var property in element.EnumerateObject())
            {
                if (TryFindProperty(property.Value, name, out value))
                {
                    return true;
                }
            }
        }
        else if (element.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in element.EnumerateArray())
            {
                if (TryFindProperty(item, name, out value))
                {
                    return true;
                }
            }
        }

        value = default;
        return false;
    }

    public static JsonElement EntityElement(JsonElement root)
    {
        if (root.ValueKind == JsonValueKind.Object &&
            ((root.TryGetProperty("id", out var id) && id.ValueKind == JsonValueKind.Object &&
              id.TryGetProperty("kind", out _)) ||
             (root.TryGetProperty("kind", out var kind) && kind.ValueKind == JsonValueKind.String &&
              root.TryGetProperty("name", out _))))
        {
            return root;
        }

        if (TryFindObject(root, candidate =>
                candidate.TryGetProperty("id", out var candidateId) &&
                candidateId.ValueKind == JsonValueKind.Object &&
                candidateId.TryGetProperty("kind", out _), out var found))
        {
            return found;
        }

        throw new Xunit.Sdk.XunitException("Result does not contain an entity summary.");
    }

    public static JsonElement Array(JsonElement root, string propertyName)
    {
        Assert.True(TryFindProperty(root, propertyName, out var value),
            $"Result must contain {propertyName}.");
        Assert.Equal(JsonValueKind.Array, value.ValueKind);
        return value;
    }

    public static bool BoolProperty(JsonElement item, string name)
    {
        Assert.True(TryFindProperty(item, name, out var value), $"Result must contain {name}.");
        Assert.Contains(value.ValueKind, new[] { JsonValueKind.True, JsonValueKind.False });
        return value.GetBoolean();
    }

    public static JsonElement ObjectInArray(JsonElement array, string propertyName, string value)
    {
        Assert.Equal(JsonValueKind.Array, array.ValueKind);
        foreach (var item in array.EnumerateArray())
        {
            if (item.ValueKind == JsonValueKind.Object &&
                item.TryGetProperty(propertyName, out var candidate) &&
                candidate.ValueKind == JsonValueKind.String &&
                string.Equals(candidate.GetString(), value, StringComparison.Ordinal))
            {
                return item;
            }
        }

        throw new Xunit.Sdk.XunitException($"Array does not contain an object with {propertyName}='{value}'.");
    }

    public static string? PropertyValueText(JsonElement? value)
    {
        if (value is not { } element || element.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
        {
            return null;
        }

        if (element.ValueKind == JsonValueKind.Object && element.TryGetProperty("value", out var inner) &&
            inner.ValueKind == JsonValueKind.String)
        {
            return inner.GetString();
        }

        return element.ValueKind == JsonValueKind.String ? element.GetString() : element.GetRawText();
    }

    public static List<JsonElement> EventObjects(JsonElement root)
    {
        var result = new List<JsonElement>();
        Collect(root);
        return result;

        void Collect(JsonElement element)
        {
            if (element.ValueKind == JsonValueKind.Object)
            {
                if (element.TryGetProperty("result", out var resultProperty) &&
                    resultProperty.ValueKind == JsonValueKind.String &&
                    element.TryGetProperty("position", out _))
                {
                    result.Add(element.Clone());
                    return;
                }

                foreach (var property in element.EnumerateObject())
                {
                    Collect(property.Value);
                }
            }
            else if (element.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in element.EnumerateArray())
                {
                    Collect(item);
                }
            }
        }
    }

    public static bool TryFindObject(JsonElement element, Func<JsonElement, bool> predicate, out JsonElement found)
    {
        if (element.ValueKind == JsonValueKind.Object)
        {
            if (predicate(element))
            {
                found = element;
                return true;
            }

            foreach (var property in element.EnumerateObject())
            {
                if (TryFindObject(property.Value, predicate, out found))
                {
                    return true;
                }
            }
        }
        else if (element.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in element.EnumerateArray())
            {
                if (TryFindObject(item, predicate, out found))
                {
                    return true;
                }
            }
        }

        found = default;
        return false;
    }

    public static EntityKey EntityKey(JsonElement item)
    {
        var identity = item.TryGetProperty("id", out var id) && id.ValueKind == JsonValueKind.Object ? id : item;
        Assert.True(identity.TryGetProperty("kind", out var kindElement), "Entity must expose kind.");
        Assert.Equal(JsonValueKind.String, kindElement.ValueKind);
        var kind = kindElement.GetString();
        Assert.Contains(kind, EntityKinds);
        Assert.True(identity.TryGetProperty("name", out var nameElement), "Entity must expose name.");
        Assert.Equal(JsonValueKind.String, nameElement.ValueKind);
        var name = Assert.IsType<string>(nameElement.GetString());
        string? topic = null;
        if (identity.TryGetProperty("topic", out var topicElement) && topicElement.ValueKind != JsonValueKind.Null)
        {
            Assert.Equal(JsonValueKind.String, topicElement.ValueKind);
            topic = topicElement.GetString();
        }

        if (identity.TryGetProperty("instanceId", out var instanceElement) &&
            instanceElement.ValueKind != JsonValueKind.Null)
        {
            Assert.Equal(JsonValueKind.String, instanceElement.ValueKind);
            Assert.True(Guid.TryParse(instanceElement.GetString(), out _));
        }

        return new EntityKey(kind!, name, topic);
    }

    public static void AssertCamelCase(JsonElement element)
    {
        if (element.ValueKind == JsonValueKind.Object)
        {
            foreach (var property in element.EnumerateObject())
            {
                Assert.False(string.IsNullOrEmpty(property.Name));
                Assert.True(char.IsLower(property.Name[0]),
                    $"Property '{property.Name}' must use camelCase.");
                AssertCamelCase(property.Value);
            }
        }
        else if (element.ValueKind == JsonValueKind.Array)
        {
            foreach (var item in element.EnumerateArray())
            {
                AssertCamelCase(item);
            }
        }
    }

    public static string SentinelBody() => McpSentinels.Body;

    public static string SentinelDescription() => McpSentinels.Description;

    public static int Utf8Length(string text) => Encoding.UTF8.GetByteCount(text);
}

internal sealed record EntityKey(string Kind, string Name, string? Topic);

internal static class ToolArguments
{
    public static Dictionary<string, object?> ListEntities(string kind, string? topic = null,
        string? search = null, int? limit = null, string? cursor = null)
    {
        var arguments = new Dictionary<string, object?> { ["kind"] = kind };
        if (topic is not null) { arguments["topic"] = topic; }
        if (search is not null) { arguments["search"] = search; }
        if (limit is not null) { arguments["limit"] = limit.Value; }
        if (cursor is not null) { arguments["cursor"] = cursor; }
        return arguments;
    }

    public static Dictionary<string, object?> Target(string kind, string name, string? topic = null)
    {
        var arguments = new Dictionary<string, object?> { ["kind"] = kind, ["name"] = name };
        if (topic is not null) { arguments["topic"] = topic; }
        return arguments;
    }

    public static Dictionary<string, object?> Messages(string kind, string name, string? topic = null,
        string? subqueue = null, int? limit = null, string? cursor = null)
    {
        var arguments = Target(kind, name, topic);
        if (subqueue is not null) { arguments["subqueue"] = subqueue; }
        if (limit is not null) { arguments["limit"] = limit.Value; }
        if (cursor is not null) { arguments["cursor"] = cursor; }
        return arguments;
    }

    public static Dictionary<string, object?> Search(string kind, string name, string? topic = null,
        string? subqueue = null, int? limit = null, string? cursor = null,
        string? messageId = null, string? correlationId = null, string? subject = null,
        string? sequence = null)
    {
        var arguments = Messages(kind, name, topic, subqueue, limit, cursor);
        if (messageId is not null) { arguments["messageId"] = messageId; }
        if (correlationId is not null) { arguments["correlationId"] = correlationId; }
        if (subject is not null) { arguments["subject"] = subject; }
        if (sequence is not null) { arguments["sequence"] = sequence; }
        return arguments;
    }

    public static Dictionary<string, object?> DeadLetters(string kind, string name, string? topic = null,
        int? limit = null, string? cursor = null)
    {
        var arguments = Target(kind, name, topic);
        if (limit is not null) { arguments["limit"] = limit.Value; }
        if (cursor is not null) { arguments["cursor"] = cursor; }
        return arguments;
    }
}
