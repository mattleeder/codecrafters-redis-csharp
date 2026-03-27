using System.Buffers;
using System.Buffers.Binary;
using System.Text;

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
    private readonly string commandArgs;

    private void ListeningPort(SessionContext session, string port, ResponseWriter writer)
    {
        writer.WriteSimpleString("OK");
    }

    private void Capabilities(SessionContext session, string feature, ResponseWriter writer)
    {
        writer.WriteSimpleString("OK");
    }

    private async Task Acknowledgements(SessionContext session, string feature, ResponseWriter writer)
    {
        // REPLCONF ACK 0
        writer.WriteArrayHeader(3);
        writer.WriteBulkString("REPLCONF");
        writer.WriteBulkString("ACK");
        writer.WriteBulkString($"{session.ReplicationOffset}");

        // TaskCompletionSource<byte[]> tcs = new();
        // PendingCommand getAck = new(
        //     new GetAckCommand(),
        //     tcs,
        //     new RespNull()
        // );
        // await session.CommandExecutor.WriteCommandAsync(getAck);
        
        // writer.WriteBytes(await tcs.Task);
    }

    public ReplconfCommand(string[] args)
    {
        command = args[0];
        commandArgs = args[1];
    }

    public async ValueTask ExecuteOnSession(SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        switch (command.ToLowerInvariant())
        {
            case "listening-port":
                ListeningPort(session, commandArgs, writer);
                break;
            case "capa":
                Capabilities(session, commandArgs, writer);
                break;
            case "getack":
                await Acknowledgements(session, commandArgs, writer);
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

    public async ValueTask ExecuteOnExecutor(CommandExecutor commandExecutor, ResponseWriter writer)
    {
        commandExecutor.AddPropagator(propgationInfo);

        writer.WriteSimpleString($"FULLRESYNC {commandExecutor.ReplicationID} {commandExecutor.ReplicationOffset}");
        WriteRDB(writer);

        await propgationInfo.Stream.WriteAsync(writer.Flush());
    }
}

class GetAckCommand : IExecutorCommand
{
    public GetAckCommand() { }

    public async ValueTask ExecuteOnExecutor(CommandExecutor commandExecutor, ResponseWriter writer)
    {
        writer.WriteBulkString($"{commandExecutor.ReplicationOffset}");
    }
}