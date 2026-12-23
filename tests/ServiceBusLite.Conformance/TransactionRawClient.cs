using Amqp;
using Amqp.Framing;
using Amqp.Sasl;
using Amqp.Transactions;
using AmqpMessage = Amqp.Message;

namespace ServiceBusLite.Conformance;

/// <summary>Minimal raw AMQP client for coordinator and transactional wire tests.</summary>
internal sealed class TransactionRawClient : IDisposable
{
    private readonly Connection _connection;
    private readonly Session _session;
    private readonly List<SenderLink> _links = [];
    private readonly Dictionary<string, SenderLink> _senders = [with(StringComparer.Ordinal)];
    private SenderLink? _controller;

    private TransactionRawClient(Connection connection)
    {
        _connection = connection;
        _session = new Session(connection);
    }

    public static async Task<TransactionRawClient> ConnectAsync(int port)
    {
        var factory = new ConnectionFactory();
        factory.SASL.Profile = SaslProfile.Anonymous;
        var connection = await factory.CreateAsync(new Address($"amqp://127.0.0.1:{port}"))
            .WaitAsync(TimeSpan.FromSeconds(5));
        return new TransactionRawClient(connection);
    }

    public async Task<Outcome> SendCommandAsync(object command)
    {
        _controller ??= CreateCoordinatorLink();
        var completion = new TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        var message = new AmqpMessage(command);
        _controller.Send(message, (_, _, outcome, state) =>
            ((TaskCompletionSource<Outcome>)state).TrySetResult(outcome), completion);
        var outcome = await completion.Task.WaitAsync(TimeSpan.FromSeconds(5));
        message.Dispose();
        return outcome;
    }

    public Task<Outcome> DischargeAsync(byte[] txnId, bool fail) =>
        SendCommandAsync(new Discharge { TxnId = txnId, Fail = fail });

    public Task<Outcome> SendTransactedAsync(string address, byte[] txnId, string body, string? messageId = null) =>
        SendTransactedAsync(address, txnId, System.Text.Encoding.UTF8.GetBytes(body), messageId);

    public async Task<Outcome> SendTransactedAsync(string address, byte[] txnId, byte[] body, string? messageId = null)
    {
        var link = GetSenderLink(address);
        var completion = new TaskCompletionSource<Outcome>(TaskCreationOptions.RunContinuationsAsynchronously);
        var message = new AmqpMessage
        {
            BodySection = new Data { Binary = body }
        };
        if (messageId is not null)
        {
            message.Properties ??= new Properties();
            message.Properties.SetMessageId(messageId);
        }
        link.Send(message, new TransactionalState { TxnId = txnId }, (_, _, outcome, state) =>
            ((TaskCompletionSource<Outcome>)state).TrySetResult(outcome), completion);
        var outcome = await completion.Task.WaitAsync(TimeSpan.FromSeconds(15));
        message.Dispose();
        return outcome;
    }

    private SenderLink GetSenderLink(string address)
    {
        if (_senders.TryGetValue(address, out var existing))
        {
            return existing;
        }

        var link = new SenderLink(_session, $"transaction-{Guid.NewGuid():N}", address);
        _links.Add(link);
        _senders.Add(address, link);
        return link;
    }

    private SenderLink CreateCoordinatorLink()
    {
        var link = new SenderLink(_session, $"coordinator-{Guid.NewGuid():N}", new Attach
        {
            Source = new Source(),
            Target = new Amqp.Transactions.Coordinator()
        }, null);
        _links.Add(link);
        return link;
    }

    public void Dispose()
    {
        foreach (var link in _links)
        {
            try
            {
                link.Close(TimeSpan.Zero);
            }
            catch
            {
            }
        }
        try
        {
            _session.Close(TimeSpan.Zero);
        }
        catch
        {
        }
        try
        {
            _connection.Close(TimeSpan.Zero);
        }
        catch
        {
        }
    }
}
