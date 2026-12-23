using System.Globalization;
using System.Text.Json;
using Microsoft.AspNetCore.Components;
using Microsoft.JSInterop;
using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

public partial class MessageGrid
{
    [Inject] private IJSRuntime JS { get; set; } = default!;

    private static readonly (string Name, Func<MessageSummary, object?> Value)[] Columns =
    [
        ("State", row => row.State.ToString()),
        ("Message ID", row => row.MessageId),
        ("Correlation ID", row => row.CorrelationId),
        ("Subject", row => row.Subject),
        ("Content type", row => row.ContentType),
        ("Dead-letter reason", row => row.DeadLetterReason),
        ("Deliveries", row => row.DeliveryCount.ToString(CultureInfo.InvariantCulture)),
        ("Bytes", row => row.EncodedSize.ToString(CultureInfo.InvariantCulture)),
        ("Scheduled for (UTC)", row => row.ScheduledFor),
        ("Enqueued (UTC)", row => row.EnqueuedAt),
        ("Expires (UTC)", row => row.ExpiresAt),
        ("Locked until (UTC)", row => row.LockedUntil)
    ];

    private IEnumerable<(string Name, Func<MessageSummary, object?> Value)> AvailableColumns =>
        Columns.Where(c => subqueue == Subqueue.DeadLetter || c.Name != "Dead-letter reason");

    private HashSet<string> hidden = ["Correlation ID", "Content type", "Expires (UTC)", "Locked until (UTC)"];
    private string propertyNames = "";
    private string[] properties = [];
    private Dictionary<(MessageKey, string), string> propertyValues = [];

    private void Toggle(string column)
    {
        if (!hidden.Remove(column))
        {
            hidden.Add(column);
        }
    }

    private static string[] ParseProperties(string names) =>
        [.. names.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries)
            .Distinct().Take(3)];

    private Task ChangePropertiesAsync()
    {
        properties = ParseProperties(propertyNames);
        propertyNames = string.Join(",", properties);
        return RefreshAsync();
    }

    private async Task<Dictionary<(MessageKey, string), string>> ReadPropertiesAsync(
        MessagePage result, CancellationToken token)
    {
        Dictionary<(MessageKey, string), string> values = [];
        if (properties.Length == 0)
        {
            return values;
        }

        foreach (var row in result.Items)
        {
            // In-process reads complete synchronously. Let a view change cancel the remaining reads.
            await Task.Yield();
            token.ThrowIfCancellationRequested();
            try
            {
                var detail = await Reader.GetMessageAsync(row.Key, token);
                if (!SameMessage(row, detail.Summary))
                {
                    continue;
                }

                foreach (var name in properties)
                {
                    var value = detail.ApplicationProperties.TryGetValue(name, out var property)
                        ? property.Value ?? "null" : "—";
                    values[(row.Key, name)] = value.Length > 256 ? value[..256] + "…" : value;
                }
            }
            catch (ManagementException ex) when (ex.Error == ManagementError.NotFound)
            {
                // A competing receiver removed the row between the page and detail reads.
            }
        }
        return values;
    }

    private sealed record View(string Name, Subqueue Subqueue, DeliveryState? State, int Limit,
        string[] Hidden, string PropertyNames);

    private string StorageKey => $"servicebus-lite.views.{Entity.Kind}";
    private List<View> views = [];
    private string viewName = "";
    private string? viewStatus;

    private const int MinColumnWidth = 4;
    private const int MaxColumnWidth = 24;
    private const string WidthStorageKey = "servicebus-lite.column-widths";
    private Dictionary<string, int> columnWidths = [];
    private string widthColumn = "Message ID";
    private int widthValue = 12;
    private string? widthStatus;

    // Inline style attributes are blocked by the Explorer's CSP; widths come from CSS data-width rules.
    private int? ColumnWidth(string column) =>
        columnWidths.TryGetValue(column, out var width) ? width : null;

    private void SyncWidth() => widthValue = columnWidths.GetValueOrDefault(widthColumn, 12);

    private async Task WidthChangedAsync(ChangeEventArgs args)
    {
        if (!int.TryParse(args.Value?.ToString(), out var value))
        {
            return;
        }

        widthValue = Math.Clamp(value, MinColumnWidth, MaxColumnWidth);
        columnWidths[widthColumn] = widthValue;
        await StoreWidthsAsync();
    }

    private async Task StoreWidthsAsync()
    {
        try
        {
            await JS.InvokeVoidAsync("localStorage.setItem", WidthStorageKey, JsonSerializer.Serialize(columnWidths));
            widthStatus = null;
        }
        catch (JSException)
        {
            widthStatus = "Browser storage unavailable. Column widths were not saved.";
        }
    }

    private async Task ResetWidthsAsync()
    {
        columnWidths.Clear();
        SyncWidth();
        await StoreWidthsAsync();
    }

    private async Task LoadWidthsAsync()
    {
        try
        {
            var json = await JS.InvokeAsync<string?>("localStorage.getItem", WidthStorageKey);
            if (json is null)
            {
                return;
            }

            var saved = JsonSerializer.Deserialize<Dictionary<string, int>>(json) ?? throw new JsonException();
            columnWidths = saved
                .Where(pair => pair.Value is >= MinColumnWidth and <= MaxColumnWidth &&
                    (pair.Key == "Sequence" || Columns.Any(c => c.Name == pair.Key)))
                .ToDictionary();
            SyncWidth();
        }
        catch (Exception ex) when (ex is JSException or JsonException)
        {
            widthStatus = "Saved column widths could not be loaded.";
        }
    }

    private ElementReference workspace;
    private MessageKey? splitAttachedFor;
    private bool layoutAttached;

    protected override async Task OnAfterRenderAsync(bool firstRender)
    {
        if (firstRender)
        {
            await LoadViewsAsync();
        }

        if (selected is null)
        {
            splitAttachedFor = null;
        }

        if (layoutAttached && (selected is null || splitAttachedFor == selected.Key))
        {
            return;
        }

        try
        {
            await using var module = await JS.InvokeAsync<IJSObjectReference>("import",
                "./" + Assets["_content/ServiceBusLite.Explorer/grid.js"]);
            await module.InvokeVoidAsync("attach", workspace);
            if (selected is not null)
            {
                await module.InvokeVoidAsync("reveal", inspector);
            }

            layoutAttached = true;
            splitAttachedFor = selected?.Key;
        }
        catch (Exception ex) when (ex is JSException or JSDisconnectedException or OperationCanceledException) { }
    }

    private async Task LoadViewsAsync()
    {
        await LoadWidthsAsync();
        try
        {
            var json = await JS.InvokeAsync<string?>("localStorage.getItem", StorageKey);
            if (json is not null)
            {
                var saved = JsonSerializer.Deserialize<List<View>>(json);
                if (saved is null || saved.Count > 10 || saved.Any(v =>
                    v is not { Name.Length: > 0 and <= 40, Limit: >= 1 and <= 100, Hidden: not null, PropertyNames.Length: <= 120 } ||
                    !Enum.IsDefined(v.Subqueue) || v.State.HasValue && !Enum.IsDefined(v.State.Value) ||
                    Entity.Kind == EntityKind.Topic && (v.Subqueue != Subqueue.Main || v.State != DeliveryState.Scheduled) ||
                    v.Hidden.Any(name => !Columns.Any(c => c.Name == name))))
                {
                    throw new JsonException();
                }

                views = [.. saved.DistinctBy(v => v.Name)];
            }
        }
        catch (Exception ex) when (ex is JSException or JsonException)
        {
            viewStatus = "Saved views could not be loaded.";
        }
        StateHasChanged();
    }

    private Task ApplyAsync(View view)
    {
        viewName = view.Name;
        hidden = [.. view.Hidden];
        propertyNames = view.PropertyNames;
        properties = ParseProperties(propertyNames);
        subqueue = view.Subqueue;
        state = view.State;
        previous.Clear();
        return LoadAsync(new(Entity, subqueue, state, Limit: view.Limit));
    }

    private Task SaveAsync()
    {
        viewName = viewName.Trim();
        if (viewName.Length is < 1 or > 40 || limit is < 1 or > 100)
        {
            viewStatus = "Enter a view name and a maximum of 1 to 100 rows.";
            return Task.CompletedTask;
        }
        var updated = views.Where(v => v.Name != viewName).ToList();
        if (updated.Count >= 10)
        {
            viewStatus = "Delete a saved view before adding another (maximum 10).";
            return Task.CompletedTask;
        }
        updated.Add(new(viewName, subqueue, state, limit, [.. hidden], propertyNames));
        return StoreAsync(updated);
    }

    private Task DeleteAsync(View view) => StoreAsync([.. views.Where(v => v != view)]);

    private async Task StoreAsync(List<View> updated)
    {
        try
        {
            await JS.InvokeVoidAsync("localStorage.setItem", StorageKey, JsonSerializer.Serialize(updated));
            views = updated;
            viewStatus = null;
        }
        catch (JSException)
        {
            viewStatus = "Browser storage unavailable. Changes were not saved.";
        }
    }

    internal static string ExactUtc(DateTimeOffset value) =>
        value.UtcDateTime.ToString("yyyy-MM-dd HH:mm:ss 'UTC'", CultureInfo.InvariantCulture);

    internal static string RelativeTime(DateTimeOffset value)
    {
        var delta = DateTimeOffset.UtcNow - value;
        var future = delta < TimeSpan.Zero;
        var span = future ? delta.Negate() : delta;
        if (span.TotalSeconds < 45)
        {
            return "just now";
        }

        if (span.TotalDays >= 30)
        {
            return value.UtcDateTime.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);
        }

        var text = span.TotalMinutes < 60 ? $"{Math.Max(1, span.Minutes)} min"
            : span.TotalHours < 24 ? $"{span.Hours} h" : $"{span.Days} d";
        return future ? $"in {text}" : $"{text} ago";
    }
}
