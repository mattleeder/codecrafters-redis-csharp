using System.Buffers;

namespace RedisClone;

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

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        XAddResult result = context.Database.XAdd(key, millisecondsTime, sequenceNumber, fieldValuePairs);
        switch (result)
        {
            case XAddSuccess success:
                writer.WriteBulkString(success.Id);
                break;
            case XAddNullBulk:
                writer.WriteBulkString(null);
                break;
            case XAddError error:
                writer.WriteSimpleError(error.Message);
                break;
            default:
                throw new CommandExecutorException("Unhandled XAddResult");
        }
    }

}

class XRangeCommand : IExecutableCommand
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
    }

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        IReadOnlyList<RedisStreamEntry>? values = context.Database.XRange(key, start, end);

        if (values == null) {
            writer.WriteBulkString(null);
            return;
        }

        // An xrange response is
        // A RESP array of arrays
        // Each inner array has 2 elements
        // 1. The entry's ID as a bulk string
        // 2. An array of key value pairs as bulk strings in the order they were added
        RedisStreamEntry streamEntry;
        writer.WriteArrayHeader(values.Count);
        for (int i = 0; i < values.Count; i++)
        {
            streamEntry = values[i];
            writer.WriteArrayHeader(2);
            writer.WriteBulkString(streamEntry.Id.AsString());

            writer.WriteArrayHeader(streamEntry.ValuePairs.Count * 2);

            foreach (KeyValuePair<string, string> kvp in streamEntry.ValuePairs)
            {
                writer.WriteBulkString(kvp.Key);
                writer.WriteBulkString(kvp.Value);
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
    public static readonly CommandFlag[] ValidFlags = new CommandFlag[] {new("BLOCK", 1)};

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


    public bool IsBlocked(DatabaseContext context)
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

    public void OnExpiry(DatabaseContext context, ResponseWriter writer)
    {
        writer.WriteArrayHeader(-1);
    }

    public void Execute(DatabaseContext context, ResponseWriter writer)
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

        writer.WriteArrayHeader(validStreamCount);
        for (int i = 0; i < streams.Length; i++)
        {
            values = streams[i];

            if (values == null) {
                // Omit
                continue;
            }

            writer.WriteArrayHeader(2);
            writer.WriteBulkString(keys[i]);
            writer.WriteArrayHeader(values.Count);
            for (int j = 0; j < values.Count; j++)
            {
                
                streamEntry = values[j];
                writer.WriteArrayHeader(2);
                writer.WriteBulkString(streamEntry.Id.AsString());

                writer.WriteArrayHeader(streamEntry.ValuePairs.Count * 2);

                foreach (KeyValuePair<string, string> kvp in streamEntry.ValuePairs)
                {
                    writer.WriteBulkString(kvp.Key);
                    writer.WriteBulkString(kvp.Value);
                }
            }
        }
    }
}