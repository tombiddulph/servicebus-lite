using System.Globalization;
using Microsoft.AspNetCore.Components;
using ServiceBusLite.Management;

namespace ServiceBusLite.Explorer;

public partial class EntitySettingsPanel
{
    [Parameter] public EntityId? Selected { get; set; }
    [Parameter] public EventCallback Changed { get; set; }

    private enum Mode { Closed, Create, Duplicate, Edit, Delete }
    private Mode mode;
    private EntityKind kind;
    private EntitySnapshot? snapshot, parent;
    private MessageCounts? counts;
    private List<string> children = [];
    private ElementReference panel;
    private bool busy, focus, conflict, deadLetter, showTable;
    private string name = "", ttl = "", duration = "", deliveries = "", entityStatus = "Active";
    private string? error, status;

    private bool ViewOnly => mode == Mode.Edit && snapshot!.ConfigurationOwned;
    private string[] Statuses => kind switch
    {
        EntityKind.Queue => ["Active", "Disabled", "SendDisabled", "ReceiveDisabled"],
        EntityKind.Topic => ["Active", "Disabled", "SendDisabled"],
        _ => ["Active", "Disabled", "ReceiveDisabled"]
    };
    private string KindName => kind.ToString().ToLowerInvariant();
    private string? ContextName => mode == Mode.Create
        ? parent is null ? null : $"in {parent.Target.Name}"
        : snapshot!.Target.Topic is { } topic ? $"{topic} / {snapshot.Target.Name}" : snapshot.Target.Name;

    protected override Task OnInitializedAsync() =>
        Selected is null ? Task.CompletedTask : OpenAsync(Mode.Closed, Selected.Kind);

    protected override async Task OnAfterRenderAsync(bool firstRender)
    {
        if (!focus)
        {
            return;
        }

        focus = false;
        await panel.FocusAsync();
    }

    private async Task OpenAsync(Mode next, EntityKind requested)
    {
        if (busy)
        {
            return;
        }

        busy = true;
        error = status = null;
        try
        {
            EntitySnapshot? topic = null;
            if (next != Mode.Create || requested == EntityKind.Subscription)
            {
                var id = Selected!;
                var current = await Manager.GetAsync(new(id.Kind, id.Name, id.Topic), default);
                if (requested == EntityKind.Subscription && next is Mode.Create or Mode.Duplicate)
                {
                    topic = next == Mode.Create ? current :
                        await Manager.GetAsync(new(EntityKind.Topic, current.Target.Topic!), default);
                }

                // Check the instance after reading versions by name so an old link cannot target a replacement.
                var observed = await Reader.GetCountsAsync(id, default);
                if (next == Mode.Delete && requested == EntityKind.Topic)
                {
                    var names = new List<string>();
                    string? continuation = null;
                    do
                    {
                        var page = await Reader.ListEntitiesAsync(new(EntityKind.Subscription, id, Continuation: continuation), default);
                        names.AddRange(page.Items.Select(item => item.Id.Name));
                        continuation = page.Continuation;
                    } while (continuation is not null);
                    children = names;
                }
                counts = observed;
                snapshot = current;
            }
            parent = topic;
            mode = next;
            kind = requested;
            conflict = false;
            focus = mode != Mode.Closed;
            var settings = mode is Mode.Edit or Mode.Duplicate ? snapshot!.Settings : null;
            name = "";
            ttl = Seconds(settings?.DefaultTimeToLive);
            duration = Seconds(settings?.LockDuration);
            deliveries = settings?.MaxDeliveryCount?.ToString(CultureInfo.InvariantCulture) ?? "";
            deadLetter = settings?.DeadLetterOnExpiration == true;
            entityStatus = settings?.Status ?? "Active";
        }
        catch (ManagementException ex)
        {
            error = ex.Error is ManagementError.StaleTarget or ManagementError.NotFound
                ? "The selection is out of date. Refresh entities and select it again."
                : "Could not verify this entity. Try again.";
        }
        finally { busy = false; }
    }

    private void Close()
    {
        mode = Mode.Closed;
        kind = Selected?.Kind ?? default;
        error = status = null;
        focus = true;
    }

    private async Task SaveAsync()
    {
        if (busy || ViewOnly || mode == Mode.Closed || conflict)
        {
            return;
        }

        error = null;
        busy = true;
        try
        {
            if (mode == Mode.Delete)
            {
                if (name != snapshot!.Target.Name)
                {
                    return;
                }

                await Manager.DeleteAsync(new(snapshot.Target, snapshot.Version, name), default);
                await Changed.InvokeAsync();
                Navigation.NavigateTo("entities");
                return;
            }
            if (!TryDuration(ttl, out var lifetime) || !TryDuration(duration, out var lease))
            {
                error = "Durations must be positive seconds with up to seven decimal places.";
                return;
            }
            int? maximum = null;
            if (deliveries.Length > 0)
            {
                if (!int.TryParse(deliveries, NumberStyles.None, CultureInfo.InvariantCulture, out var count) || count <= 0)
                {
                    error = "Maximum deliveries must be a positive whole number.";
                    return;
                }
                maximum = count;
            }
            var settings = new EntitySettings(lifetime, maximum, lease,
                kind == EntityKind.Topic ? null : deadLetter, entityStatus);
            var result = mode == Mode.Edit
                ? await Manager.UpdateAsync(new(snapshot!.Target, snapshot.Version, settings), default)
                : await Manager.CreateAsync(new(new(kind, name, parent?.Target.Name), settings, parent?.Version), default);
            var verb = mode == Mode.Edit ? "Updated" : "Created";
            snapshot = result;
            Close();
            status = $"{verb} {result.Target.Kind.ToString().ToLowerInvariant()} {result.Target.Name}.";
            await Changed.InvokeAsync();
        }
        catch (ManagementException ex)
        {
            conflict = ex.Error is ManagementError.StaleTarget or ManagementError.NotFound;
            error = ex.Error switch
            {
                ManagementError.InvalidRequest => ex.Message,
                ManagementError.StaleTarget or ManagementError.NotFound => "The entity changed or was removed. Review the latest settings before trying again.",
                ManagementError.Uncertain => "The outcome is unknown. Refresh entities before trying again.",
                _ => "Could not save the change. Try again."
            };
            if (conflict)
            {
                await Changed.InvokeAsync();
            }
        }
        finally { busy = false; }
    }

    private static string Seconds(TimeSpan? value) => value is null ? "" :
        (value.Value.Ticks / (decimal)TimeSpan.TicksPerSecond).ToString(CultureInfo.InvariantCulture);

    private static bool TryDuration(string text, out TimeSpan? value)
    {
        value = null;
        if (text.Length == 0)
        {
            return true;
        }

        if (!decimal.TryParse(text, NumberStyles.AllowDecimalPoint, CultureInfo.InvariantCulture, out var seconds)
            || seconds <= 0 || seconds > long.MaxValue / (decimal)TimeSpan.TicksPerSecond)
        {
            return false;
        }

        var ticks = seconds * TimeSpan.TicksPerSecond;
        if (ticks != decimal.Truncate(ticks))
        {
            return false;
        }

        value = TimeSpan.FromTicks((long)ticks);
        return true;
    }
}
