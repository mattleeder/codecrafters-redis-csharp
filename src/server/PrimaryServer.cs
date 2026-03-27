using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging;

namespace RedisClone;

class PrimaryServer : Server
{
    private async Task RouteCommand(PendingCommand pendingCommand, SessionContext session)
    {
        if (pendingCommand.Command is ISessionCommand sessionCommand)
        {
            await HandleSessionCommand(sessionCommand, session);
        }
        else if (session.IsTransactionActive)
        {
            await HandleTransactionCommand(pendingCommand, session);
        }
        else
        {
            await HandleCommand(pendingCommand, session);
        }
    }

    protected override async Task HandleClient(TcpClient client)
    {
        SimpleBufferedStream stream = new(streamFactory.CreateStream(client.GetStream()), CompileTimeConfiguration.BufferedStreamSize);

        SessionContext session = sessionContextFactory(
            (IPEndPoint)client.Client.RemoteEndPoint!,
            stream, 
            commandExecutor,
            serverConfiguration 
        )
        .Build();

        await RunClientLoop(client, session, RouteCommand);
    }

    public PrimaryServer(PrimaryServerDependencies deps) : base(deps) { }

    public override async Task Run(CancellationToken cancellationToken = default)
    {
        Task executorTask = Task.Run(() => commandExecutor.Run(), CancellationToken.None);
        _ = executorTask.ContinueWith((antecedent) => logger.LogCritical("Executor crashed: {Exception}", antecedent.Exception),
            TaskContinuationOptions.OnlyOnFaulted);

        await ListenForClients(cancellationToken);
    }
}