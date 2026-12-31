using System.Buffers;
using System.Text.Unicode;
using ServiceBusLite.Management;

namespace ServiceBusLite.Tool;

internal sealed partial class Dashboard
{
    private EntityId? _inspectedEntity;
    private EntityId? _returnEntity;
    private Subqueue _subqueue;
    private readonly List<long> _messagePages = [0];
    private int MessagePageIndex => _messagePages.Count - 1;
    private long? _nextSequence;
    private IReadOnlyList<MessageSummary> _messages = [];
    private MessageKey? _selectedMessage;
    private bool _detailPending;

    private void ResetMessages()
    {
        _messagePages.Clear();
        _messagePages.Add(0);
        ChangePage();
    }

    private void ApplyMessages(MessagePage result)
    {
        MessageKey? selected = Selected(_messages)?.Key;
        _messages = result.Items;
        if (_selectedMessage != null && !_messages.Any(m => m.Key == _selectedMessage))
        {
            _selectedMessage = null;
            _detailPending = false;
            _detailView.Text = "Message disappeared or entity was recreated.";
        }
        _nextSequence = result.NextSequence;
        _status.Text = $"{Safe(_inspectedEntity?.Name)} — {_subqueue} messages, page {MessagePageIndex + 1}" + (_messages.Count == 0 ? " (empty)" : "");
        var table = CreateTable("Message ID", "State", "Deliveries", "Dead reason");
        foreach (var message in _messages)
        {
            table.Rows.Add(Short(message.MessageId, 20), message.State.ToString(), Number(message.DeliveryCount), Short(message.DeadLetterReason, 32));
        }
        ShowGrid(table, _messages, m => m.Key == selected);
    }

    private void ShowDetail(MessageDetail detail)
    {
        var message = detail.Summary;
        _detailView.Text = $"Message {Safe(message.MessageId)} (sequence {message.Key.SequenceNumber}) — body: {Preview(detail)}";
    }

    private static string Preview(MessageDetail detail)
    {
        const int limit = 4096;
        var body = detail.Body.Span;
        if (detail.BodyKind is "data" or "value:string")
        {
            var prefix = body[..Math.Min(body.Length, limit)];
            var chars = new char[prefix.Length];
            var status = Utf8.ToUtf16(prefix, chars, out _, out int written,
                replaceInvalidSequences: false, isFinalBlock: body.Length <= limit);
            // A valid UTF-8 character may straddle the preview boundary.
            if (status is OperationStatus.Done or OperationStatus.NeedMoreData)
            {
                string text = new(chars, 0, written);
                if (!text.Any(c => char.IsControl(c) && c is not ('\r' or '\n' or '\t')))
                {
                    return Safe(text) + (body.Length > limit ? "…" : "");
                }
            }
        }
        return $"{body.Length} bytes ({Safe(detail.BodyKind)})";
    }
}
