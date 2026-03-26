namespace RedisClone;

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

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        int length = context.Database.RPush(key, values);
        if (length == -1)
        {
            writer.WriteSimpleError($"{key} exists and is not list");
            return;
        }
        writer.WriteInteger(length);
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

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        int length = context.Database.LPush(key, values);
        if (length == -1)
        {
            writer.WriteSimpleError($"{key} exists and is not list");
            return;
        }
        writer.WriteInteger(length);
    }
}

class LRangeCommand : IExecutableCommand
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

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        IReadOnlyList<string> values = context.Database.LRange(key, start, stop);
        writer.WriteArrayHeader(values.Count);
        for (int i = 0; i < values.Count; i++)
        {
            writer.WriteBulkString(values[i]);
        }
    }
}

class LLenCommand : IExecutableCommand
{
    private readonly string key;
    public LLenCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
    }

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        int length = context.Database.ListLength(key);
        writer.WriteInteger(length);
    }
}

class LPopCommand : IExecutableCommand, IWrites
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

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        IReadOnlyList<string> values = context.Database.LPop(key, count);
        if (values.Count == 1)
        {
            writer.WriteBulkString(values[0]);
            return;
        }

        writer.WriteArrayHeader(values.Count);
        for (int i = 0; i < values.Count; i++)
        {
            writer.WriteBulkString(values[i]);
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

        if (waitTimeSeconds == 0)
        {
            WaitTimeMs = int.MaxValue;
        }
        else
        {
            WaitTimeMs = (int)Math.Ceiling(waitTimeSeconds * 1000);
        }
        BlockingKeys = new string[] {key};
    }

    public bool IsBlocked(DatabaseContext context)
    {
        return context.Database.ListLength(key) == 0;
    }

    public void OnExpiry(DatabaseContext context, ResponseWriter writer)
    {
        writer.WriteArrayHeader(-1);
    }

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        // Is blocked should be checked prior to calling
        IReadOnlyList<string> values = context.Database.LPop(key);

        if (values.Count == 0)
        {
            throw new CommandExecutorException("BLPOP got empty list");
        }
        
        writer.WriteArrayHeader(2);
        writer.WriteBulkString(key);
        writer.WriteBulkString(values[0]);
    }
}