using System.Buffers;
using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging;

namespace RedisClone;

class ReplicaServer : Server
{
    private readonly TcpClient primaryConnection;

    private void ClosePrimaryConnection()
    {
        logger.LogWarning("Closing connection");
        primaryConnection.Close();
    }

    // @TODO: should return to external clients
    private void HandleServerError(Exception exception)
    {
        logger.LogError("{Exception}", exception);
    }

    private async Task PerformReplicationHandshake(SimpleBufferedStream bufferedStream)
    {
        await ReplicationHandshake.PerformHandshake(bufferedStream, respReader, respWriter, serverConfiguration, logger);
    }

    private async Task HandlePrimaryConnectionCommand(PendingCommand pendingCommand)
    {
        await commandExecutor.WriteCommandAsync(pendingCommand);
        byte[] serverMessage = await pendingCommand.Tcs.Task;
        logger.LogInformation("Server response: {response}", encoding.GetString(serverMessage));
    }

    private async Task HandleWriteCommand(SessionContext session)
    {
        ArrayBufferWriter<byte> writer = new();
        respWriter.WriteSimpleError("Replica cannot process write commands", writer);
        await session.UnderlyingStream.WriteAsync(writer.WrittenMemory);
        logger.LogInformation("Server response: {response}", encoding.GetString(writer.WrittenSpan));
    }

    private async Task HandlePrimaryConnection(SimpleBufferedStream bufferedStream)
    {
        SessionContext session = sessionContextFactory(
            (IPEndPoint)primaryConnection.Client.RemoteEndPoint!,
            bufferedStream, 
            commandExecutor,
            serverConfiguration 
        )
        .Build();

        await RunClientLoop(primaryConnection, session, RoutePrimaryCommand);
    }

    private async Task RoutePrimaryCommand(PendingCommand pendingCommand, SessionContext session)
    {
        if (pendingCommand.Command is ISessionCommand sessionCommand)
        {
            await HandleSessionCommand(sessionCommand, session);
        }
        else
        {
            await HandlePrimaryConnectionCommand(pendingCommand);
        }

        // This whole setup is kind of hacky, every SessionContext now tracks ReplicationOffset
        // just so we can use it here. Its only 64 bits but still feels like theres a better way to do
        // this. Same with creating a writer to measure the length.
        
        // ArrayBufferWriter<byte> lengthWriter = new();
        // respWriter.WriteValue(pendingCommand.RespCommand, lengthWriter);
        // session.ReplicationOffset += lengthWriter.WrittenMemory.Length;

        session.ResponseWriter.WriteValue(pendingCommand.RespCommand);
        session.ReplicationOffset += session.ResponseWriter.Flush().Length;

        logger.LogInformation("Command: '{Resp Command}', Length: {Command Length}", pendingCommand.RespCommand, lengthWriter.WrittenMemory.Length);
    }

    private async Task RouteRegularCommand(PendingCommand pendingCommand, SessionContext session)
    {
        if (pendingCommand.Command is IWrites)
        {
            await HandleWriteCommand(session);
        }
        else if (pendingCommand.Command is ISessionCommand sessionCommand)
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

        await RunClientLoop(client, session, RouteRegularCommand);
    }

    public ReplicaServer(ReplicaServerDependencies deps) : base(deps)
    {
        primaryConnection = deps.Client;
    }

    public override async Task Run(CancellationToken cancellationToken = default)
    {
        if (serverConfiguration.PrimaryEndPoint == null)
        {
            throw new ArgumentNullException("Primary End Point should not be null");
        }

        Task executorTask = Task.Run(() => commandExecutor.Run(), CancellationToken.None);
        _ = executorTask.ContinueWith((antecedent) => logger.LogCritical("Executor crashed: {Exception}", antecedent.Exception),
            TaskContinuationOptions.OnlyOnFaulted);

        primaryConnection.Connect(serverConfiguration.PrimaryEndPoint);
        Stream primaryUnderlyingStream = streamFactory.CreateStream(primaryConnection.GetStream());
        SimpleBufferedStream bufferedPrimaryStream = new(primaryUnderlyingStream, CompileTimeConfiguration.BufferedStreamSize);

        logger.LogInformation("Replica server connected to {Connection}", primaryConnection.Client.RemoteEndPoint);

        await PerformReplicationHandshake(bufferedPrimaryStream);
        
        _ = Task.Run(() => HandlePrimaryConnection(bufferedPrimaryStream), CancellationToken.None);

        await ListenForClients(cancellationToken);
    }

    public override void Dispose()
    {
        base.Dispose();
        primaryConnection?.Dispose();
    }
}