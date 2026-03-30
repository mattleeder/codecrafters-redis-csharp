using System.Buffers;
using System.Net;

namespace RedisClone;

class InfoCommand : ISessionCommand
{
    private readonly string infoKey;
    public InfoCommand(string[] args)
    {
        infoKey = args[0];
    }

    public ValueTask ExecuteOnSession(SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        switch (infoKey.ToLowerInvariant())
        {
            case "replication":
                writer.WriteBulkString($"role:{session.ServerConfiguration.RoleString}\nmaster_replid:{session.ServerConfiguration.ReplicationId}\nmaster_repl_offset:{session.ServerConfiguration.ReplicationOffset}");

                break;
            default:
                throw new CommandParserException($"Could not understand INFO '{infoKey}'");
        }
        return new();
    }
}

class ReplconfCommand : ISessionCommand
{
    private readonly string command;
    private readonly string[] commandArgs;

    private void ListeningPort(SessionContext session, ResponseWriter writer)
    {
        string port = commandArgs[0];
        writer.WriteSimpleString("OK");
    }

    private void Capabilities(SessionContext session, ResponseWriter writer)
    {
        writer.WriteSimpleString("OK");
    }

    private void Acknowledgements(SessionContext session, ResponseWriter writer)
    {
        // REPLCONF ACK 0
        writer.WriteArrayHeader(3);
        writer.WriteBulkString("REPLCONF");
        writer.WriteBulkString("ACK");
        writer.WriteBulkString($"{session.ReplicationOffset}");
    }

    private async Task ReceiveAck(SessionContext session)
    {
        if (!long.TryParse(commandArgs[0], out long offset))
        {
            throw new CommandParserException($"ReceiveAck could not parse {commandArgs[0]} as long");
        }

        // Update ReplicaOffsets in in command executor
        UpdateAckCommand updateAckCommand = new(session.IPEndPoint, offset);

        // Queue command
        await session.CommandExecutor.WriteCommandAsync(new PendingCommand(
            updateAckCommand,
            new TaskCompletionSource<byte[]>(),
            new RespNull()
        ));

    }

    public ReplconfCommand(string[] args)
    {
        command = args[0];
        commandArgs = args[1..^0];
    }

    public async ValueTask ExecuteOnSession(SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        switch (command.ToLowerInvariant())
        {
            case "listening-port":
                ListeningPort(session, writer);
                break;
            case "capa":
                Capabilities(session, writer);
                break;
            case "getack":
                Acknowledgements(session, writer);
                break;
            case "ack":
                await ReceiveAck(session);
                break;
            default:
                throw new CommandParserException($"REPLCONF could not understand command '{command}'");
        }
    }
}

class PSyncCommand : ISessionCommand
{
    private readonly string replicationId;
    private readonly long replicationOffset;

    public PSyncCommand(string[] args)
    {
        replicationId = args[0];
        
        if (!long.TryParse(args[1], out replicationOffset)) {
            throw new CommandParserException($"Could not parse {args[1]} as integer");
        }
    }

    public async ValueTask ExecuteOnSession(SessionContext session)
    {
        if (replicationId == "?" && replicationOffset == -1)
        {         
            // The AddReplicaCommand will write the FULLRESYNC {ReplicationID} {ReplicationOffset}
            // {RDB file} directly to the stream, this is to ensure we return the exact offset after
            // adding the new replica is processed while avoiding other commands being processed
            // and propagated before the stream has been written to. This puts more work on the
            // executor but is necessary for correctness
            TaskCompletionSource<byte[]> tcs = new();
            PendingCommand addReplica = new(
                new AddReplicaCommand(new PropgationInfo(session.IPEndPoint, session.UnderlyingStream)),
                tcs,
                new RespNull()
            );
            await session.CommandExecutor.WriteCommandAsync(addReplica);

            // We do not have to await the tcs as the stream is written directly
            // Once the command has been written to the queue we will return to
            // the session command handler which will write an empty array to the stream
            // which writes nothing and then returns

            // This method could potentially be avoided by adding some state onto CommandPropagator
            // that tracks whether the full resync string has been sent, and if it hasnt it wont
            // process its command queue. We would need a way to communicate to the CommandPropagator
            // either through a task or by moving its creation here and maintaining a reference to it.
            // However, I'm unsure if the executor will need to stop in the future anyway during 
            // synchronisation operations and replication shouldnt be a frequent process so we will
            // leave it this way for now and revisit it at a later point.
            
            // @TODO: revisit this
        }
    }
}

class AddReplicaCommand : IExecutorCommand
{
    private readonly PropgationInfo propgationInfo;

    private void WriteRDB(ResponseWriter writer)
    {
        ArrayBufferWriter<byte> rdbFile = new();
        RDBWriter.WriteMagicString(rdbFile);
        RDBWriter.WriteVersionNumber(rdbFile);
        RDBWriter.WriteEOF(rdbFile);

        writer.WriteRDB(rdbFile.WrittenSpan.ToArray());
    }

    public AddReplicaCommand(PropgationInfo propgationInfo)
    {
        this.propgationInfo = propgationInfo;
    }

    public async ValueTask<bool> ExecuteOnExecutor(CommandExecutor commandExecutor, ResponseWriter writer, PendingCommand pendingCommand)
    {
        commandExecutor.AddPropagator(propgationInfo);

        writer.WriteSimpleString($"FULLRESYNC {commandExecutor.ReplicationID} {commandExecutor.ReplicationOffset}");
        WriteRDB(writer);

        await propgationInfo.Stream.WriteAsync(writer.Flush());
        return true;
    }
}

class WaitCommand : IExecutorCommand
{
    private int numReplicas;
    private int waitTimeMs;

    public WaitCommand(string[] args)
    {
        if(!int.TryParse(args[0], out numReplicas))
        {
            throw new CommandParserException($"WaitCommand failed to parse {args[0]} to int");
        }

        if(!int.TryParse(args[1], out waitTimeMs))
        {
            throw new CommandParserException($"WaitCommand failed to parse {args[1]} to int");
        }
    }

    public async ValueTask<bool> ExecuteOnExecutor(CommandExecutor commandExecutor, ResponseWriter writer, PendingCommand pendingCommand)
    {
        long targetOffset = 0;// commandExecutor.ReplicationOffset;

        // Check is we already meet the threshold
        int count = commandExecutor.CountAcknowledged(targetOffset);

        if (count >= numReplicas || waitTimeMs == 0)
        {
            writer.WriteInteger(count);
            // Return true so the executor resolves the task
            return true;
        }

        // Create a No-op pending command that sends REPLCONF GETACK * to all replicas
        PendingCommand replconfCommand = new(
            new NoOpCommand(),
            new TaskCompletionSource<byte[]>(),
            RespCommands.ReplconfGetAck
        );

        await commandExecutor.WriteCommandAsync(replconfCommand);

        // Create a PendingWait 
        Task timerTask = Task.Delay(waitTimeMs);

        commandExecutor.AddPendingWait(new PendingWait(
            numReplicas,
            targetOffset,
            pendingCommand,
            timerTask
        ));

        // The PendingCommand task will be completed when the PendingWait gets picked up
        // Return false as we are handling the task completion (via PendingWait)
        return false;
    }
}

class NoOpCommand : IWrites
{
    // This command does nothing, its purpose is to provide a way to propagate custom respCommands
    // to replica servers
    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        
    }
}

class UpdateAckCommand : IExecutorCommand
{
    private readonly IPEndPoint ipEndPoint;
    private readonly long offset;

    public UpdateAckCommand(IPEndPoint ipEndPoint, long offset) {
        this.ipEndPoint = ipEndPoint;
        this.offset = offset;
    }

    public ValueTask<bool> ExecuteOnExecutor(CommandExecutor commandExecutor, ResponseWriter writer, PendingCommand pendingCommand)
    {
        Console.WriteLine($"UpdateAck {ipEndPoint}: {offset}");
        commandExecutor.ReplicaOffsets[ipEndPoint] = offset;
        commandExecutor.CheckWaitingClients();
        return new(true);
    }


}