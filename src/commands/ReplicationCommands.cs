using System.Buffers;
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

    private void Acknowledgements(SessionContext session, string feature, ResponseWriter writer)
    {
        // REPLCONF ACK 0
        writer.WriteArrayHeader(3);
        writer.WriteBulkString("REPLCONF");
        writer.WriteBulkString("ACK");
        writer.WriteBulkString("0");
    }

    public ReplconfCommand(string[] args)
    {
        command = args[0];
        commandArgs = args[1];
    }

    public ValueTask ExecuteOnSession(SessionContext session)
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
                Acknowledgements(session, commandArgs, writer);
                break;
            default:
                throw new CommandParserException($"REPLCONF could not understand command '{command}'");
        }

        return new();
    }
}

class PSyncCommand : ISessionCommand
{
    private readonly string replicationId;
    private readonly long replicationOffset;

    private void WriteRDB(ResponseWriter writer)
    {
        ArrayBufferWriter<byte> rdbFile = new();
        RDBWriter.WriteMagicString(rdbFile);
        RDBWriter.WriteVersionNumber(rdbFile);
        RDBWriter.WriteEOF(rdbFile);

        writer.WriteRDB(rdbFile.WrittenSpan.ToArray());
    }

    public PSyncCommand(string[] args)
    {
        replicationId = args[0];
        
        if (!long.TryParse(args[1], out replicationOffset)) {
            throw new CommandParserException($"Could not parse {args[1]} as integer");
        }
    }

    public ValueTask ExecuteOnSession(SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        if (replicationId == "?" && replicationOffset == -1)
        {
            writer.WriteSimpleString($"FULLRESYNC {session.ServerConfiguration.ReplicationId} {0}");
            WriteRDB(writer);

            // Command propagator will not be null on a primary server
            // but will be on a replica, so we must do this in case a replica is sent a PSync command
            // for some reason
            if (session.CommandPropagator == null)
            {
                throw new InvalidOperationException("Command propagator is null when trying to add replica");
            }

            session.CommandPropagator.AddReplica(session.IPEndPoint, session.UnderlyingStream);
            return new();
        }
        return new();
    }
}