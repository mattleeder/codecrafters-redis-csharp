using System.Buffers;
using System.Text;

namespace RedisClone;

interface ICommand
{
    void Execute(RedisContext context, ArrayBufferWriter<byte> writer);
}

interface IWrites : ICommand { }

interface IBlockingCommand : ICommand
{
    string[] BlockingKeys { get; }
    int WaitTimeMs { get; } // MaxBlockTime is 2147483647ms which is ~600hrs
    bool IsBlocked(RedisContext context);
    void OnExpiry(RedisContext context, ArrayBufferWriter<byte> writer); // Writes response when timer expires
}

interface IWakesBlockedCommands : ICommand
{
    string[] WakingKeys { get; }
}

interface ISessionCommand : ICommand
{
    // Session Commands are never sent to the command executor and will throw an exception if they are
    // they may however dispatch commands to the executor see ExecCommand
    // Execute should be implemented as a no-op as the command executor will throw if it sees one.
    ValueTask ExecuteOnSession(SessionContext session, ArrayBufferWriter<byte> writer);
}

static class CommandRegistry
{
    private static readonly Dictionary<string, CommandInfo> registry = new(StringComparer.OrdinalIgnoreCase)
    {
        {"PING", new (
            "PING",
            0,
            0,
            null,
            _ => new PingCommand()
            )},

        {"ECHO", new (
            "ECHO",
            1,
            1,
            null,
            args => new EchoCommand(args)
            )},

        {"SET", new (
            "SET",
            2,
            4,
            new CommandFlag[]
            {
                new("PX", 1)
            },
            args => new SetCommand(args)
            )},

        {"GET", new (
            "GET",
            1,
            1,
            null,
            args => new GetCommand(args)
            )},

        {"RPUSH", new (
            "RPUSH",
            2,
            -1,
            null,
            args => new RPushCommand(args)
        )},

        {"LPUSH", new (
            "LPUSH",
            2,
            -1,
            null,
            args => new LPushCommand(args)
        )},

        {"LRANGE", new (
            "LRANGE",
            3,
            3,
            null,
            args => new LRangeCommand(args)
        )},

        {"LLEN", new (
            "LLEN",
            1,
            1,
            null,
            args => new LLenCommand(args)
        )},

        {"LPOP", new (
            "LPOP",
            1,
            2,
            null,
            args => new LPopCommand(args)
        )},

        {"BLPOP", new (
            "BLPOP",
            2,
            2,
            null,
            args => new BLPopCommand(args)
        )},

        {"TYPE", new (
            "TYPE",
            1,
            1,
            null,
            args => new TypeCommand(args)
        )},

        {"XADD", new (
            "XADD",
            4,
            -1,
            null,
            args => new XAddCommand(args)
        )},

        {"XRANGE", new (
            "XRANGE",
            3,
            3,
            null,
            args => new XRangeCommand(args)
        )},

        {"XREAD", new (
            "XREAD",
            3, // treat "streams" as arg
            -1,
            new CommandFlag[]
            {
                new("BLOCK", 1)
            },
            args => new XReadCommand(args)
        )},

        {"INCR", new (
            "INCR",
            1,
            1,
            null,
            args => new IncrCommand(args)
        )},

        {"MULTI", new (
            "MULTI",
            0,
            0,
            null,
            _ => new MultiCommand()
        )},

        {"EXEC", new (
            "EXEC",
            0,
            0,
            null,
            _ => new ExecCommand()
        )},

        {"DISCARD", new (
            "DISCARD",
            0,
            0,
            null,
            _ => new DiscardCommand()
        )},

        {"INFO", new (
            "INFO",
            1,
            1,
            null,
            args => new InfoCommand(args)
        )},

        {"REPLCONF", new (
            "REPLCONF",
            2,
            2,
            null,
            args => new ReplconfCommand(args)
        )},

        {"PSYNC", new (
            "PSYNC",
            2,
            2,
            null,
            args => new PSyncCommand(args)
        )}
    };

    public static CommandInfo GetCommandInfo(string commandName)
    {
        if (!registry.TryGetValue(commandName, out var commandInfo) || commandInfo == null)
        {
            throw new CommandParserException($"Unknown command: '{commandName}'");
        }

        return commandInfo;
    }
}

class FlagParser
{
    private readonly Dictionary<string, string[]> parsedFlags = new(StringComparer.OrdinalIgnoreCase);

    public FlagParser(string[] args, CommandFlag[] validFlags)
    {
        var argsEnumerator = ((IEnumerable<string>)args).GetEnumerator();
        while (argsEnumerator.MoveNext())
        {
            string arg = argsEnumerator.Current.ToUpperInvariant();

            CommandFlag? flag = validFlags.FirstOrDefault(f => f.Name == arg);
            if (flag != null)
            {
                string[] values = Array.Empty<string>();
                if (flag.ArgCount > 0)
                {
                    values = new string[flag.ArgCount];
                    for (int i = 0; i < flag.ArgCount; i++)
                    {
                        if (!argsEnumerator.MoveNext())
                            throw new CommandParserException($"{flag.Name} requires {flag.ArgCount} argument(s).");
                        values[i] = argsEnumerator.Current;
                    }
                }

                parsedFlags[flag.Name] = values;
            }
        }
    }

    public bool HasFlag(string name) => parsedFlags.ContainsKey(name);

    public string[] GetFlagValues(string name) => parsedFlags.TryGetValue(name, out var vals) ? vals : Array.Empty<string>();
}

class CommandFlag
{
    // Flags cannot have optinal arguments
    public string Name { get; }
    public int ArgCount { get; } // 0 for switch, >0 for args

    public CommandFlag(string name, int argCount)
    {
        Name = name.ToUpperInvariant();
        ArgCount = argCount;
    }
}

class CommandInfo
{
    public string Name { get; }
    public int MinArgs { get; }
    public int MaxArgs { get; } // Includes flags
    public CommandFlag[] Flags { get; }
    public Func<string[], ICommand> Factory { get; }

    public CommandInfo(string name, int minArgs, int maxArgs, CommandFlag[]? flags, Func<string[], ICommand> factory)
    {
        Name = name;
        MinArgs = minArgs;
        MaxArgs = maxArgs;
        Flags = flags ?? Array.Empty<CommandFlag>();
        Factory = factory;
    }
}

class PingCommand : ICommand
{
    public PingCommand()
    {
        
    }
    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        RespWriter.WriteSimpleString("PONG", context.Encoding, writer);
    }
}

class EchoCommand : ICommand
{
    private readonly string message;
    public EchoCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        message = args[0];
    }
    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        RespWriter.WriteBulkString(message, context.Encoding, writer);
    }
}

class SetCommand : ICommand, IWrites
{
    private readonly string key;
    private readonly string value;
    
    private readonly int? px = null;
    public SetCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        value = args[1];

        // Parse flags
        CommandInfo commandInfo = CommandRegistry.GetCommandInfo("SET");
        FlagParser parsedFlags = new(args[2..], commandInfo.Flags);

        if (parsedFlags.HasFlag("PX"))
        {
            string[] pxVals = parsedFlags.GetFlagValues("PX");
            bool pxParseSuccess = int.TryParse(pxVals[0], out int pxParsed);
            if (!pxParseSuccess)
            {
                throw new CommandParserException($"Could not parse {pxVals[0]} to integer.");
            }
            px = pxParsed;
        }
    }
    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        DateTimeOffset expiryTime = px != null
            ? DateTimeOffset.Now.AddMilliseconds(px.Value)
            : DateTimeOffset.MaxValue;

        context.Database.Set(key, value, expiryTime);
        RespWriter.WriteSimpleString("OK", context.Encoding, writer);
    }
}

class GetCommand : ICommand
{
    private readonly string key;
    public GetCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory Args
        key = args[0];
    }
    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        context.Database.TryGetString(key, out RedisString? value);
        if (value == null)
        {
            RespWriter.WriteBulkString(null, context.Encoding, writer); // Null bulk
            return;
        }
        RespWriter.WriteBulkString(value.Value, context.Encoding, writer);
    }
}

class RPushCommand : IWakesBlockedCommands, IWrites
{
    private readonly string key;
    private readonly List<string> values;
    private readonly string[] wakingKeys;
    public string[] WakingKeys => wakingKeys;
    public RPushCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        values = args[1..].ToList();

        wakingKeys = new string[] { key };
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        int length = context.Database.RPush(key, values);
        if (length == -1)
        {
            RespWriter.WriteSimpleError($"{key} exists and is not list", context.Encoding, writer);
            return;
        }
        RespWriter.WriteInteger(length, context.Encoding, writer);
    }
}

class LPushCommand : IWakesBlockedCommands, IWrites
{
    private readonly string key;
    private readonly List<string> values;
    private readonly string[] wakingKeys;
    public string[] WakingKeys => wakingKeys;
    public LPushCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        values = args[1..].ToList();

        wakingKeys = new string[] { key };
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        int length = context.Database.LPush(key, values);
        if (length == -1)
        {
            RespWriter.WriteSimpleError($"{key} exists and is not list", context.Encoding, writer);
            return;
        }
        RespWriter.WriteInteger(length, context.Encoding, writer);
    }
}

class LRangeCommand : ICommand
{
    private readonly string key;
    private readonly int start;
    private readonly int stop;
    public LRangeCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        bool startParsed = int.TryParse(args[1], out start);
        if (!startParsed)
        {
            throw new CommandParserException($"Lrange could not parse {args[1]} to int");
        }
        bool stopParsed = int.TryParse(args[2], out stop);
        if (!stopParsed)
        {
            throw new CommandParserException($"Lrange could not parse {args[2]} to int");
        }
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        IReadOnlyList<string> values = context.Database.LRange(key, start, stop);
        RespWriter.WriteArrayHeader(values.Count, context.Encoding, writer);
        for (int i = 0; i < values.Count; i++)
        {
            RespWriter.WriteBulkString(values[i], context.Encoding, writer);
        }
    }
}

class LLenCommand : ICommand
{
    private readonly string key;
    public LLenCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        int length = context.Database.Length(key);
        RespWriter.WriteInteger(length, context.Encoding, writer);
    }
}

class LPopCommand : ICommand, IWrites
{
    private readonly string key;
    private readonly int count = 1;
    public LPopCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];

        if (args.Length > 1)
        {
            if (!int.TryParse(args[1], out count))
            {
                throw new CommandParserException($"LPop could not parse {args[1]} at int");
            }
            if (count < 1)
            {
                throw new CommandParserException("Count must be >= 1");
            }          
        }
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        IReadOnlyList<string> values = context.Database.LPop(key, count);
        if (values.Count == 1)
        {
            RespWriter.WriteBulkString(values[0], context.Encoding, writer);
            return;
        }

        RespWriter.WriteArrayHeader(values.Count, context.Encoding, writer);
        for (int i = 0; i < values.Count; i++)
        {
            RespWriter.WriteBulkString(values[i], context.Encoding, writer);
        }

    }
}

class BLPopCommand : IBlockingCommand, IWrites
{
    private readonly string key;
    public string[] BlockingKeys { get; }
    public int WaitTimeMs { get; }
    public BLPopCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];

        bool parseWaitTimeSecondsSuccess = float.TryParse(args[1], out float waitTimeSeconds);
        if (!parseWaitTimeSecondsSuccess)
        {
            throw new CommandParserException($"BLPop failed to parse {args[1]} to int");
        }
        WaitTimeMs = (int)Math.Ceiling(waitTimeSeconds * 1000);
        BlockingKeys = new string[] {key};
    }

    public bool IsBlocked(RedisContext context)
    {
        return context.Database.Length(key) == 0;
    }

    public void OnExpiry(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        RespWriter.WriteArrayHeader(-1, context.Encoding, writer);
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        // Is blocked should be checked prior to calling
        IReadOnlyList<string> values = context.Database.LPop(key);

        if (values.Count == 0)
        {
            throw new CommandExecutorException("BLPOP got empty list");
        }
        
        RespWriter.WriteArrayHeader(2, context.Encoding, writer);
        RespWriter.WriteBulkString(key, context.Encoding, writer);
        RespWriter.WriteBulkString(values[0], context.Encoding, writer);
    }
}

class TypeCommand : ICommand
{
    private readonly string key;

    public TypeCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        RespWriter.WriteSimpleString(context.Database.Type(key), context.Encoding, writer);
    }
}

class XAddCommand : IWakesBlockedCommands, IWrites
{
    private readonly string key;
    private readonly long? millisecondsTime;
    private readonly long? sequenceNumber;
    private readonly string[] fieldValuePairs;
    private readonly string[] wakingKeys;
    public string[] WakingKeys => wakingKeys;

    public XAddCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        string id = args[1];
        string[] idParts = id.Split('-');
        
        if (idParts.Length > 2)
        {
            throw new CommandParserException("Expected id to be of the form <number>-<number> or *");
        }

        if (idParts.Length == 2)
        {
            if (idParts[0] != "*")
            {
                bool parsedMillisecondsTime = long.TryParse(idParts[0], out long nonNullMillisecondsTime);
                if (!parsedMillisecondsTime)
                {
                    throw new CommandParserException("Could not parse first part of id");
                }
                millisecondsTime = nonNullMillisecondsTime;
            }

            if (idParts[1] != "*")
            {
                bool parsedSequenceNumber = long.TryParse(idParts[1], out long nonNullSequenceNumber);
                if (!parsedSequenceNumber)
                {
                    throw new CommandParserException("Could not parse second part of id");
                }
                sequenceNumber = nonNullSequenceNumber;
            }
        }

        fieldValuePairs = args[2..];

        if (fieldValuePairs.Length % 2 != 0)
        {
            throw new CommandParserException("Field value must be provided in pairs");
        }

        wakingKeys = new string[] { key };
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        XAddResult result = context.Database.XAdd(key, millisecondsTime, sequenceNumber, fieldValuePairs);
        switch (result)
        {
            case XAddSuccess success:
                RespWriter.WriteBulkString(success.Id, context.Encoding, writer);
                break;
            case XAddNullBulk:
                RespWriter.WriteBulkString(null, context.Encoding, writer);
                break;
            case XAddError error:
                RespWriter.WriteSimpleError(error.Message, context.Encoding, writer);
                break;
            default:
                throw new CommandExecutorException("Unhandled XAddResult");
        }
    }

}

class XRangeCommand : ICommand
{
    private readonly string key;
    private readonly RedisStreamId? start;
    private readonly RedisStreamId? end;

    private static RedisStreamId? ParseRangeId(string id, bool isStart)
    {
        if (isStart && id == "-")
        {
            return null; // beginning of stream
        }

        if (!isStart && id == "+")
        {
            return null; // end of stream
        }

        string[] idParts = id.Split("-");

        if (idParts.Length > 2)
        {
            throw new CommandParserException("Expected id to be of the form <number>-<number>");
        }

        if (!long.TryParse(idParts[0], out long millisecondsTime))
        {
            throw new CommandParserException($"Could not parse {idParts[0]} as milliseconds time");
        }

        long sequenceNumber;
        if (idParts.Length == 2)
        {
            if (!long.TryParse(idParts[1], out sequenceNumber))
            {
                throw new CommandParserException($"Could not parse {idParts[1]} as sequence number");
            }
        }
        else
        {
            sequenceNumber = isStart ? 0 : long.MaxValue;
        }

        return new(millisecondsTime, sequenceNumber);            
    }
    
    public XRangeCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        string startId = args[1];
        string endId = args[2];

        start = ParseRangeId(startId, true);
        end = ParseRangeId(endId, false);

        Console.WriteLine($"Start: {start?.MillisecondsTime}-{start?.SequenceNumber}");
        Console.WriteLine($"End: {end?.MillisecondsTime}-{end?.SequenceNumber}");
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        IReadOnlyList<RedisStreamEntry>? values = context.Database.XRange(key, start, end);

        if (values == null) {
            RespWriter.WriteBulkString(null, context.Encoding, writer);
            return;
        }

        // An xrange response is
        // A RESP array of arrays
        // Each inner array has 2 elements
        // 1. The entry's ID as a bulk string
        // 2. An array of key value pairs as bulk strings in the order they were added
        RedisStreamEntry streamEntry;
        RespWriter.WriteArrayHeader(values.Count, context.Encoding, writer);
        for (int i = 0; i < values.Count; i++)
        {
            streamEntry = values[i];
            RespWriter.WriteArrayHeader(2, context.Encoding, writer);
            RespWriter.WriteBulkString(streamEntry.Id.AsString(), context.Encoding, writer);

            foreach (KeyValuePair<string, string> kvp in streamEntry.ValuePairs)
            {
                RespWriter.WriteArrayHeader(2, context.Encoding, writer);
                RespWriter.WriteBulkString(kvp.Key, context.Encoding, writer);
                RespWriter.WriteBulkString(kvp.Value, context.Encoding, writer);
            }
        }
    }
}

class XReadCommand : IBlockingCommand
{
    private readonly string[] keys;
    private RedisStreamId[] ids = Array.Empty<RedisStreamId>();
    private readonly bool isBlocking;
    private readonly int blockMilliseconds = 0;
    private readonly bool onlyNext = false;
    private IReadOnlyList<RedisStreamEntry>?[]? cachedStreams;

    public string[] BlockingKeys { get => keys; }
    public int WaitTimeMs { get => blockMilliseconds; }

    private static RedisStreamId ParseId(string idString)
    {
        string[] idParts = idString.Split("-");

        if (idParts.Length != 2)
        {
            throw new CommandParserException($"Expected id to be of the form <number>-<number> but got {idString}");
        }

        if (!long.TryParse(idParts[0], out long millisecondsTime))
        {
            throw new CommandParserException($"Could not parse {idParts[0]} as milliseconds time");
        }

        if (!long.TryParse(idParts[1], out long sequenceNumber))
        {
            throw new CommandParserException($"Could not parse {idParts[0]} as milliseconds time");
        }

        return new(millisecondsTime, sequenceNumber);
    }

    public XReadCommand(string [] args)
    {
        // Length must be checked before calling
        // Mandatory args
        int streamsIndex = Array.FindIndex(args, a => a.Equals("STREAMS", StringComparison.OrdinalIgnoreCase));

        if (streamsIndex == -1)
        {
            throw new CommandParserException($"Could not find 'STREAMS' keyword");
        }

        int keysStart = streamsIndex + 1;

        // Check for $ ID
        if (args[keysStart..].Length == 2 && args[keysStart + 1] == "$")
        {
            onlyNext = true;
            keys = new string[] { args[keysStart] };
        }
        else
        {
            if ((args.Length - keysStart) % 2 != 0)
            {
                throw new CommandParserException($"Expected same number of keys and ids but got an uneven number of keys and ids");
            }

            int idIndex = keysStart + ((args.Length - keysStart) / 2);
            keys = args[keysStart..idIndex];
            ids = args[idIndex..].Select(ParseId).ToArray();
        }


        // Parse flags
        CommandInfo commandInfo = CommandRegistry.GetCommandInfo("XREAD");
        FlagParser parsedFlags = new(args[..streamsIndex], commandInfo.Flags);

        if (parsedFlags.HasFlag("BLOCK"))
        {
            isBlocking = true;
            string[] blockArg = parsedFlags.GetFlagValues("BLOCK");
            if(!int.TryParse(blockArg[0], out blockMilliseconds))
            {
                throw new CommandParserException($"In BLOCK flag could not parse {blockArg[0]} as int");
            }

            if (blockMilliseconds < 0)
            {
                throw new CommandParserException($"BLOCK time must be > 0 got {blockMilliseconds}");
            }

            if (blockMilliseconds == 0)
            {
                blockMilliseconds = int.MaxValue;
            }
        }
    }


    public bool IsBlocked(RedisContext context)
    {
        if (!isBlocking)
        {
            return false;
        }

        // For $ IDs we snapshot the current stream top here on first call.
        // This is the only place we have access to context before being parked.
        // We need to store the last added streamId and use this for execute,
        // then return true as it is blocking.
        // After we have stored the last added streamId, then ids.Length == 1
        // and this block will not be called again.
        if (onlyNext && ids.Length == 0)
        {
            RedisStreamId? result = context.Database.GetStreamTop(keys[0]);
            ids = new RedisStreamId[] { result.GetValueOrDefault(new(0, 0)) };
            return true;
        }

        cachedStreams = context.Database.XRead(keys, ids);
        // Count is different to Execute as we need non-empty streams
        int validStreamCount = cachedStreams.Count(s => s != null && s.Count > 0);
        
        if (validStreamCount == 0)
        {
            cachedStreams = null;
            return true;
        }

        return false;
    }

    public void OnExpiry(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        Console.WriteLine($"XREAD expired with timer {WaitTimeMs}ms");
        RespWriter.WriteArrayHeader(-1, context.Encoding, writer);
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        // IsBlocked may already populate cachedStreams if it returned false
        IReadOnlyList<RedisStreamEntry>?[] streams = cachedStreams ?? context.Database.XRead(keys, ids);

        // An xread response is
        // A RESP array of arrays
        // Each inner array has 2 elements
        //  1. The stream key
        //  2. An array of arrays that contain 2 parts:
        //      1. The entry's ID as a bulk string
        //      2. A flat array of key value pairs as bulk strings in the order they were added
        IReadOnlyList<RedisStreamEntry>? values;
        RedisStreamEntry streamEntry;

        // Discard nulls entirely
        // These mean the stream doesnt exist at all
        // Whereas an empty means the stream exists
        // But nothing matched the range
        int validStreamCount = streams.Count(s => s != null);

        RespWriter.WriteArrayHeader(validStreamCount, context.Encoding, writer);
        for (int i = 0; i < streams.Length; i++)
        {
            values = streams[i];

            if (values == null) {
                // Omit
                continue;
            }

            RespWriter.WriteArrayHeader(2, context.Encoding, writer);
            RespWriter.WriteBulkString(keys[i], context.Encoding, writer);
            RespWriter.WriteArrayHeader(values.Count, context.Encoding, writer);
            for (int j = 0; j < values.Count; j++)
            {
                
                streamEntry = values[j];
                RespWriter.WriteArrayHeader(2, context.Encoding, writer);
                RespWriter.WriteBulkString(streamEntry.Id.AsString(), context.Encoding, writer);

                RespWriter.WriteArrayHeader(streamEntry.ValuePairs.Count * 2, context.Encoding, writer);

                foreach (KeyValuePair<string, string> kvp in streamEntry.ValuePairs)
                {
                    RespWriter.WriteBulkString(kvp.Key, context.Encoding, writer);
                    RespWriter.WriteBulkString(kvp.Value, context.Encoding, writer);
                }
            }
        }
    }
}

class IncrCommand : ICommand, IWrites
{
    private readonly string key;
    public IncrCommand(string[] args)
    {
        key = args[0];
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer)
    {
        try
        {
            long result = context.Database.Incr(key);
            RespWriter.WriteInteger(result, context.Encoding, writer);
        }
        catch (RedisDatabaseException exception)
        {
            RespWriter.WriteSimpleError(exception.Message, context.Encoding, writer);
        }
    }
}

class MultiCommand : ISessionCommand
{
    public MultiCommand() { }

    public ValueTask ExecuteOnSession(SessionContext session, ArrayBufferWriter<byte> writer)
    {
        if (!session.StartTransaction())
        {
            RespWriter.WriteSimpleError("ERR MULTI calls cannot be nested", session.Encoding, writer);
            return new();
        }

        RespWriter.WriteSimpleString("OK", session.Encoding, writer);
        return new();
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer) {}
}

class ExecCommand : ISessionCommand
{
    public ExecCommand() { }

    public async ValueTask ExecuteOnSession(SessionContext session, ArrayBufferWriter<byte> writer)
    {
        if (!session.IsTransactionActive)
        {
            RespWriter.WriteSimpleError("ERR EXEC without MULTI", session.Encoding, writer);
            return;
        }

        try
        {
            RespWriter.WriteArrayHeader(session.TransactionQueueCount(), session.Encoding, writer);
            while (session.GetNextTransactionCommand(out PendingCommand? command))
            {
                // @TODO: should dispatch all commands then wait for them to finish
                await session.CommandChannel.WriteAsync(command);
                byte[] result = await command.Tcs.Task;
                writer.Write(result);
            }
        }
        finally
        {
            session.EndTransaction();
        }
        return;
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer) {}
}

class DiscardCommand : ISessionCommand
{
    public DiscardCommand() { }

    public ValueTask ExecuteOnSession(SessionContext session, ArrayBufferWriter<byte> writer)
    {
        if (!session.EndTransaction())
        {
            RespWriter.WriteSimpleError("ERR DISCARD without MULTI", session.Encoding, writer);
            return new();
        }

        session.ClearTransactionQueue();
        RespWriter.WriteSimpleString("OK", session.Encoding, writer);
        return new();
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer) {}
}

class InfoCommand : ISessionCommand
{
    private readonly string infoKey;
    public InfoCommand(string[] args)
    {
        infoKey = args[0];
    }

    public ValueTask ExecuteOnSession(SessionContext session, ArrayBufferWriter<byte> writer)
    {
        switch (infoKey.ToLowerInvariant())
        {
            case "replication":
                RespWriter.WriteBulkString($"role:{session.ServerConfiguration.RoleString()}\nmaster_replid:{session.ServerConfiguration.ReplicationId}\nmaster_repl_offset:{session.ServerConfiguration.ReplicationOffset}", session.Encoding, writer);

                break;
            default:
                throw new CommandParserException($"Could not understand INFO '{infoKey}'");
        }
        return new();
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer) {}
}

class ReplconfCommand : ISessionCommand
{
    private readonly string command;
    private readonly string commandArgs;
    public ReplconfCommand(string[] args)
    {
        command = args[0];
        commandArgs = args[1];
    }

    private async Task ListeningPort(SessionContext session, string port, ArrayBufferWriter<byte> writer)
    {
        RespWriter.WriteSimpleString("OK", session.Encoding, writer);
    }

    private async Task Capabilities(SessionContext session, string feature, ArrayBufferWriter<byte> writer)
    {
        RespWriter.WriteSimpleString("OK", session.Encoding, writer);
    }

    private async Task Acknowledgements(SessionContext session, string feature, ArrayBufferWriter<byte> writer)
    {
        // REPLCONF ACK 0
        RespWriter.WriteArrayHeader(3, session.Encoding, writer);
        RespWriter.WriteBulkString("REPLCONF", session.Encoding, writer);
        RespWriter.WriteBulkString("ACK", session.Encoding, writer);
        RespWriter.WriteBulkString("0", session.Encoding, writer);
        // RespWriter.WriteSimpleString("REPLCONF ACK 0", session.Encoding, writer);
    }

    public async ValueTask ExecuteOnSession(SessionContext session, ArrayBufferWriter<byte> writer)
    {
        switch (command.ToLowerInvariant())
        {
            case "listening-port":
                await ListeningPort(session, commandArgs, writer);
                break;
            case "capa":
                await Capabilities(session, commandArgs, writer);
                break;
            case "getack":
                await Acknowledgements(session, commandArgs, writer);
                break;
            default:
                throw new CommandParserException($"REPLCONF could not understand command '{command}'");
        }

        return;
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer) {}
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

    private void WriteRDB(ArrayBufferWriter<byte> writer)
    {
        ArrayBufferWriter<byte> rdbFile = new();
        RDBWriter.WriteMagicString(rdbFile);
        RDBWriter.WriteVersionNumber(rdbFile);
        RDBWriter.WriteEOF(rdbFile);

        // $<length_of_file>\r\n<binary_contents_of_file>
        writer.Write(Encoding.UTF8.GetBytes($"${rdbFile.WrittenSpan.Length}\r\n"));
        writer.Write(rdbFile.WrittenSpan.ToArray());
    }

    public ValueTask ExecuteOnSession(SessionContext session, ArrayBufferWriter<byte> writer)
    {
        if (replicationId == "?" && replicationOffset == -1)
        {
            RespWriter.WriteSimpleString($"FULLRESYNC {session.ServerConfiguration.ReplicationId} {0}", session.Encoding, writer);
            WriteRDB(writer);

            // @TODO: add connection to propagator
            CommandPropagator.AddReplica(session.IPEndPoint, session.RawStream);
            return new();
        }
        return new();
    }

    public void Execute(RedisContext context, ArrayBufferWriter<byte> writer) {}
}

class CommandParserException : Exception
{
    public CommandParserException(string message) : base(message) {}
}

static class CommandParser
{
    private static string ConvertToString(RespValue respValue)
    {
        return respValue switch
        {
            RespSimpleString simpleString => simpleString.Value,
            RespInteger integer => integer.Value.ToString(),
            RespBulkString bulkString => bulkString.Value ?? throw new CommandParserException("Null bulk string not allowed."),
            _ => throw new CommandParserException($"Unsupported argument type {respValue.GetType()}")
        };
    }

    private static string[] ExtractTokens(RespValue respValue)
    {
        switch(respValue)
        {
            case RespSimpleString simpleString:
                return new string[]{ simpleString.Value };

            case RespInteger respInteger:
                return new string[]{ ConvertToString(respInteger) };

            case RespBulkString bulkString:
                if (bulkString.Value == null)
                {
                    throw new CommandParserException("Command Bulk String cannot be null");
                }
                return new string[]{ bulkString.Value };

            case RespArray array:
                if (array == null || array.Elements == null || array!.Elements.Count == 0)
                {
                    throw new CommandParserException("Command array cannot be empty");
                }
                return array.Elements.Select(ConvertToString).ToArray();

            default:
                throw new CommandParserException($"Unsupported argument type {respValue.GetType()}");

        }

    }

    public static ICommand Parse(RespValue respValue)
    {
        string[] tokens = ExtractTokens(respValue);
        string commandName = tokens[0];
        string[] args = tokens[1..];

        CommandInfo commandInfo = CommandRegistry.GetCommandInfo(commandName);

        if (args.Length > Configuration.MaxCommandArgs)
        {
            throw new CommandParserException("Exceeded argument cap");
        }

        if (args.Length < commandInfo.MinArgs)
        {
            throw new CommandParserException($"{commandName} requires at least {commandInfo.MinArgs} argument(s)");
        }

        if (commandInfo.MaxArgs != -1 && args.Length > commandInfo.MaxArgs)
        {
            throw new CommandParserException($"{commandName} takes at most {commandInfo.MaxArgs} argument(s)");
        }

        return commandInfo.Factory(args);
    }
}