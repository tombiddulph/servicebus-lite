using ServiceBusLite;

using var shutdown = new CancellationTokenSource();
Console.CancelKeyPress += (_, args) =>
{
    args.Cancel = true;
    shutdown.Cancel();
};
using var host = new AmqpHost(5672);
host.Start();
Console.WriteLine("AMQP ready on 127.0.0.1:5672. Queue: orders (volatile). Press Ctrl+C to stop.");
shutdown.Token.WaitHandle.WaitOne();
