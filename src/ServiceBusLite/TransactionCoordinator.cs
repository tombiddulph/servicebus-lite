
using Amqp;
using Amqp.Framing;
using Amqp.Listener;
using Amqp.Transactions;

namespace ServiceBusLite;
internal sealed class TransactionCoordinator(AmqpHost host)
{
    public void Attach(AttachContext attachContext)
    {
        attachContext.Complete(new CoordinatorLinkEndpoint(this, attachContext.Link.Session.Connection), 100);
    }

    public void OnMessage(CoordinatorLinkEndpoint link, MessageContext context)
    {
        DeliveryState response;
        try
        {
            response = context.Message.BodySection switch
            {
                AmqpValue { Value: Declare { GlobalId: null } } => new Declared
                {
                    TxnId = host.DeclareTransaction(link)
                },
                AmqpValue { Value: Declare } => new Rejected
                {
                    Error = new Error(ErrorCode.NotImplemented)
                    {
                        Description = "Global transaction identifiers are not supported."
                    }
                },
                AmqpValue { Value: Discharge discharge } => Discharge(link, discharge),
                _ => new Rejected
                {
                    Error = new Error(ErrorCode.InvalidField)
                    {
                        Description = "The transaction command is invalid."
                    }
                }
            };
        }
        catch (AmqpException exception)
        {
            response = new Rejected { Error = exception.Error };
        }
        catch (Exception)
        {
            response = new Rejected
            {
                Error = new Error(ErrorCode.InternalError)
                {
                    Description = "The transaction command failed."
                }
            };
        }

        var message = context.Message;
        context.Link.DisposeMessage(message, response, true);
        message.Dispose();
    }

    private DeliveryState Discharge(CoordinatorLinkEndpoint link, Discharge discharge)
    {
        if (discharge.TxnId is not { Length: > 0 })
        {
            return new Rejected
            {
                Error = new Error(ErrorCode.InvalidField)
                {
                    Description = "The transaction identifier is required."
                }
            };
        }

        var error = host.DischargeTransaction(discharge.TxnId, discharge.Fail, link);
        return error is null
            ? new Accepted()
            : new Rejected { Error = error };
    }

    public void OnLinkClosed(CoordinatorLinkEndpoint link) => host.RollbackTransactions(link);

    internal sealed class CoordinatorLinkEndpoint(TransactionCoordinator owner, Connection connection) : LinkEndpoint
    {
        internal Connection Connection { get; } = connection;

        public override void OnMessage(MessageContext messageContext) => owner.OnMessage(this, messageContext);

        public override void OnFlow(FlowContext flowContext)
        {
        }

        public override void OnDisposition(DispositionContext dispositionContext)
        {
        }

        public override void OnLinkClosed(ListenerLink link, Error error) => owner.OnLinkClosed(this);
    }
}
