using System.Data;
using System.Text;
using ServiceBusLite.Management;
using XenoAtom.Terminal;
using XenoAtom.Terminal.UI;
using XenoAtom.Terminal.UI.Controls;
using XenoAtom.Terminal.UI.DataGrid;
using XenoAtom.Terminal.UI.Input;

namespace ServiceBusLite.Tool;

internal sealed partial class Dashboard
{
    private readonly IManagementReader _reader;
    private readonly IActivityReader _activity;
    private readonly Func<string?> _latestNotice;
    private readonly CancellationToken _cancellationToken;
    private readonly TextBlock _heading = new();
    private readonly TextBlock _status = new();
    private readonly TextBlock _notice = new();
    private readonly TextBlock _events = new();
    private readonly TextBlock _detailView = new() { Wrap = true, MaxHeight = 6 };
    private readonly TextBlock _footer = new("q quit  Tab switch  Enter open  Esc back  n/p");
    private readonly DataGridControl _grid = new() { ReadOnly = true, IsSelectable = false, AutoFocus = true };
    private readonly List<string?> _pages = [null];
    private IReadOnlyList<EntitySummary> _entities = [];
    private string? _nextPage;
    private int Page => _pages.Count - 1;
    private EntityKind _kind = EntityKind.Queue;
    private EntityId? _parent;
    private int _generation;
    private Task _refreshTask = Task.CompletedTask;
    private long _activityPosition = -1;
    private Guid _activityInstance;
    private string _activityText = "";

    internal Dashboard(IManagementReader reader, IActivityReader activity, Func<string?> latestNotice, CancellationToken cancellationToken)
    {
        _reader = reader;
        _activity = activity;
        _latestNotice = latestNotice;
        _cancellationToken = cancellationToken;
        Root = new DashboardLayout(new DockLayout(
            new VStack(_heading, _status, _notice),
            _grid,
            new VStack(_detailView, _events, _footer)), OnKeyDown);
        _grid.VerticalAlignment = Align.Stretch;
        _grid.RemoveCommand("DataGrid.Copy");
        _heading.Text = "ServiceBusLite — starting";
        _status.Text = "Loading…";
    }

    internal Visual Root { get; }

    internal static async Task RunAsync(IManagementReader reader, IActivityReader activity, Func<string?> latestNotice, CancellationToken cancellationToken)
    {
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var dashboard = new Dashboard(reader, activity, latestNotice, stop.Token);
        await using var session = Terminal.Open();
        // The Unix input worker can save its terminal settings after the app enters raw mode.
        // Keep the original settings until both the app and the worker have stopped.
        using var mode = session.Instance.UseRawMode();
        await using var app = new TerminalApp(dashboard.Root, session.Instance, new TerminalAppOptions { HostKind = XenoAtom.Terminal.UI.Hosting.TerminalHostKind.Fullscreen });
        Task polling = dashboard.PollAsync(stop.Token);
        try
        {
            await app.RunAsync(cancellationToken);
        }
        finally
        {
            await session.Instance.StopInputAsync(CancellationToken.None);
            await stop.CancelAsync();
            try
            {
                await polling;
            }
            catch (OperationCanceledException)
            {
            }
            await dashboard._refreshTask;
        }
    }

    private async Task PollAsync(CancellationToken token)
    {
        while (!token.IsCancellationRequested)
        {
            Root.App?.Post(() => _ = Refresh());
            await Task.Delay(TimeSpan.FromSeconds(1), token);
        }
    }

    internal Task Refresh()
    {
        if (!_refreshTask.IsCompleted || _cancellationToken.IsCancellationRequested)
        {
            return _refreshTask;
        }

        var app = Root.App;
        if (app == null)
        {
            return Task.CompletedTask;
        }
        int requestGeneration = _generation;
        long lastActivity = _activityPosition;
        Guid lastInstance = _activityInstance;
        var query = new EntityQuery(_kind, _parent, Continuation: _pages[Page], Limit: 50, IncludeCounts: true);
        var messageQuery = _inspectedEntity == null ? null : new MessageQuery(_inspectedEntity, _subqueue, FromSequence: _messagePages[MessagePageIndex], Limit: 50);
        var detailKey = _detailPending ? _selectedMessage : null;
        _refreshTask = Task.Run(async () =>
        {
            try
            {
                var broker = await _reader.GetBrokerAsync(_cancellationToken);
                var result = messageQuery == null ? await _reader.ListEntitiesAsync(query, _cancellationToken) : null;
                var messageResult = messageQuery == null ? null : await _reader.ListMessagesAsync(messageQuery, _cancellationToken);
                var detail = detailKey == null ? null : await _reader.GetMessageAsync(detailKey, _cancellationToken);
                var activityStatus = _activity.GetActivityStatus();
                string? newActivity = null;
                if (!activityStatus.Enabled)
                {
                    newActivity = "Activity capture disabled";
                }
                else if (activityStatus.Latest != lastActivity || activityStatus.BrokerInstanceId != lastInstance)
                {
                    var recent = _activity.ReadActivity(new ActivityQuery(activityStatus.BrokerInstanceId, activityStatus.Latest));
                    string events = string.Join(" | ", recent.Events.Take(3).Select(e => $"{Safe(e.Result)} {Safe(e.EntityPath)}"));
                    newActivity = events.Length == 0 ? "" : "Recent: " + events;
                }
                string? currentNotice = _latestNotice();
                app.Post(() =>
                {
                    if (requestGeneration != _generation)
                    {
                        return;
                    }

                    _activityPosition = activityStatus.Latest;
                    _activityInstance = activityStatus.BrokerInstanceId;
                    if (newActivity != null)
                    {
                        _activityText = newActivity;
                    }

                    _heading.Text = $"ServiceBusLite {(broker.Ready ? "ready" : "not ready")} | AMQP {broker.LocalAmqpPort?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "-"} | admin {broker.LocalAdminPort?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "-"} | {Safe(broker.StorageMode)}";
                    _status.Text = $"{(_parent is null ? _kind.ToString() + "s" : "Subscriptions: " + Safe(_parent.Name))}  page {Page + 1}" + (result?.Items.Count == 0 ? " (empty)" : "");
                    _notice.Text = string.IsNullOrEmpty(currentNotice) ? "" : Safe(currentNotice);
                    _events.Text = _activityText;
                    if (messageResult != null)
                    {
                        ApplyMessages(messageResult);
                        if (detail != null && _selectedMessage == detail.Summary.Key)
                        {
                            _detailPending = false;
                            ShowDetail(detail);
                        }
                    }
                    else if (result != null)
                    {
                        ApplyEntities(result);
                    }
                });
            }
            catch (OperationCanceledException) when (_cancellationToken.IsCancellationRequested)
            {
            }
            catch (Exception ex)
            {
                app.Post(() =>
                {
                    if (requestGeneration != _generation)
                    {
                        return;
                    }

                    if (_inspectedEntity != null && ex is ManagementException { Error: ManagementError.NotFound or ManagementError.StaleTarget })
                    {
                        _messages = [];
                        _nextSequence = null;
                        ClearGrid();
                    }
                    if (detailKey != null || (_inspectedEntity != null && ex is ManagementException { Error: ManagementError.NotFound or ManagementError.StaleTarget }))
                    {
                        _selectedMessage = null;
                        _detailPending = false;
                        _detailView.Text = ex is ManagementException { Error: ManagementError.NotFound or ManagementError.StaleTarget }
                            ? "Message disappeared or entity was recreated."
                            : "Message detail unavailable.";
                    }
                    _status.Text = $"Stale data: {Safe(ex.Message)}";
                });
            }
        });
        _ = _refreshTask.ContinueWith(_ => app.Post(() =>
        {
            if (!_cancellationToken.IsCancellationRequested && requestGeneration != _generation)
            {
                _ = Refresh();
            }
        }), CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        return _refreshTask;
    }

    private void ApplyEntities(EntityPage result)
    {
        EntityId? selected = _grid.CurrentCell.Row >= 0 && _grid.CurrentCell.Row < _entities.Count ? _entities[_grid.CurrentCell.Row].Id : null;
        _entities = result.Items;
        _nextPage = result.Continuation;
        var table = new DataTable();
        foreach (string column in new[] { "Name", "Act", "Dead", "Lock", "Def", "Sched", "Recv", "Note" })
        {
            table.Columns.Add(column);
        }

        foreach (var item in _entities)
        {
            var counts = item.Counts;
            bool topic = item.Id.Kind == EntityKind.Topic;
            table.Rows.Add(Short(item.Id.Name, 20), topic ? "-" : Number(counts?.Active), topic ? "-" : Number(counts?.DeadLetter),
                topic ? "-" : Number(counts?.Locked), topic ? "-" : Number(counts?.Deferred), Number(counts?.Scheduled),
                topic ? "-" : Number(counts?.AttachedReceivers), counts is { Active: > 0, AttachedReceivers: 0 } ? "No receivers" : "");
        }
        _grid.Document = new DataGridDataTableDocument(table);
        int index = selected is null ? 0 : FindIndex(_entities, e => e.Id == selected);
        if (_entities.Count > 0)
        {
            _grid.CurrentCell = new DataGridCell(Math.Max(0, index), 0);
        }
    }

    private static int FindIndex<T>(IReadOnlyList<T> items, Func<T, bool> matches)
    {
        for (int i = 0; i < items.Count; i++)
        {
            if (matches(items[i]))
            {
                return i;
            }
        }
        return -1;
    }

    private static string Short(string? value, int limit)
    {
        string text = Safe(value);
        if (text.Length <= limit)
        {
            return text;
        }

        int length = limit - 1;
        if (char.IsHighSurrogate(text[length - 1]))
        {
            length--;
        }
        return text[..length] + "…";
    }

    private static string Number(int? number) => number?.ToString(System.Globalization.CultureInfo.InvariantCulture) ?? "-";

    private void Navigate()
    {
        _pages.Clear();
        _pages.Add(null);
        ChangePage();
    }

    private void ChangePage()
    {
        _generation++;
        if (_inspectedEntity == null)
        {
            _entities = [];
            _nextPage = null;
        }
        else
        {
            _messages = [];
            _nextSequence = null;
            _selectedMessage = null;
            _detailPending = false;
            _detailView.Text = "";
        }
        ClearGrid();
        Refresh();
    }

    private void MovePage(bool forward)
    {
        if (_inspectedEntity != null)
        {
            if (forward && _nextSequence is long next)
            {
                _messagePages.Add(next);
            }
            else if (!forward && MessagePageIndex > 0)
            {
                _messagePages.RemoveAt(MessagePageIndex);
            }
            else
            {
                return;
            }
        }
        else if (forward && _nextPage != null)
        {
            _pages.Add(_nextPage);
        }
        else if (!forward && Page > 0)
        {
            _pages.RemoveAt(Page);
        }
        else
        {
            return;
        }
        ChangePage();
    }

    private void OnKeyDown(object? sender, KeyEventArgs e)
    {
        if (e.Char is 'q' or 'Q' or '\x03' || (e.Char is 'c' or 'C' && e.Modifiers.HasFlag(TerminalModifiers.Ctrl)))
        {
            Root.App?.Stop();
            e.Handled = true;
            return;
        }
        if (e.Key == TerminalKey.Tab && _inspectedEntity == null)
        {
            _parent = null;
            _kind = _kind == EntityKind.Queue ? EntityKind.Topic : EntityKind.Queue;
            Navigate();
            e.Handled = true;
        }
        else if (HandleInspectorKey(e))
        {
            return;
        }
        else if (e.Key == TerminalKey.Enter && _grid.CurrentCell.Row >= 0 && _grid.CurrentCell.Row < _entities.Count && _entities[_grid.CurrentCell.Row].Id.Kind == EntityKind.Topic)
        {
            _parent = _entities[_grid.CurrentCell.Row].Id;
            _kind = EntityKind.Subscription;
            Navigate();
            e.Handled = true;
        }
        else if (e.Key == TerminalKey.Escape && _parent != null)
        {
            _parent = null;
            _kind = EntityKind.Topic;
            Navigate();
            e.Handled = true;
        }
        else if (e.Char is 'n' or 'N' or 'p' or 'P')
        {
            MovePage(e.Char is 'n' or 'N');
            e.Handled = true;
        }
    }

    private void ClearGrid()
    {
        _grid.Document = new DataGridDataTableDocument(new DataTable());
        _status.Text = "Loading…";
    }

    private sealed class DashboardLayout : ContentVisual
    {
        public DashboardLayout(Visual content, EventHandler<KeyEventArgs> onKeyDown)
        {
            Content = content;
            AddHandler(KeyDownEvent, onKeyDown, handledEventsToo: true);
        }
    }

    internal static string Safe(string? value)
    {
        if (value == null)
        {
            return "";
        }

        var result = new StringBuilder(value.Length);
        foreach (char ch in value)
        {
            if (char.IsControl(ch) || ch is >= '\u007f' and <= '\u009f' || char.GetUnicodeCategory(ch) == System.Globalization.UnicodeCategory.Format)
            {
                result.Append(System.Globalization.CultureInfo.InvariantCulture, $"\\u{(int)ch:x4}");
            }
            else
            {
                result.Append(ch);
            }
        }

        return result.ToString();
    }
}
