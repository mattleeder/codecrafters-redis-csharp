using System.Buffers;
using System.Runtime.Caching;

namespace RedisClone;

interface ICommand
{
    ValueTask<byte[]> Execute(RedisContext context);
}

class CommandRegistryException : Exception
{
    public CommandRegistryException(string message) : base(message) {}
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
            args => new PingCommand(args)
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
        )}
    };

    public static CommandInfo GetCommandInfo(string commandName)
    {
        if (!registry.TryGetValue(commandName, out var commandInfo) || commandInfo == null)
            throw new CommandRegistryException($"Unknown command: {commandName}");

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
    public PingCommand(string[] args)
    {
        
    }
    public async ValueTask<byte[]> Execute(RedisContext context)
    {
        return RespWriter.WriteSimpleString("PONG", context.Encoding);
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
    public ValueTask<byte[]> Execute(RedisContext context)
    {
        return new ValueTask<byte[]>(RespWriter.WriteBulkString(message, context.Encoding));
    }
}

class SetCommand : ICommand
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
                throw new CommandParserException($"Could not parse {pxVals[0]} to integer.");
            px = pxParsed;
        }
    }
    public ValueTask<byte[]> Execute(RedisContext context)
    {
        DateTimeOffset expiryTime = px != null
            ? DateTimeOffset.Now.AddMilliseconds(px.Value)
            : DateTimeOffset.MaxValue;

        Console.WriteLine(expiryTime);
        context.Database.Set(key, value, expiryTime);
        return new ValueTask<byte[]>(RespWriter.WriteSimpleString("OK", context.Encoding));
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
    public ValueTask<byte[]> Execute(RedisContext context)
    {
        context.Database.TryGet(key, out string? value);
        if (value == null)
            return new ValueTask<byte[]>(RespWriter.WriteBulkString(null, context.Encoding)); // Null bulk
        return new ValueTask<byte[]>(RespWriter.WriteBulkString(value, context.Encoding));
    }
}

class RPushCommand : ICommand
{
    private readonly string key;
    private readonly List<string> values;
    public RPushCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        values = args[1..].ToList();
    }

    public ValueTask<byte[]> Execute(RedisContext context)
    {
        int length = context.Database.RPush(key, values);
        if (length == -1)
        {
            return new ValueTask<byte[]>(RespWriter.WriteSimpleError($"{key} exists and is not list", context.Encoding));
        }
        return new ValueTask<byte[]>(RespWriter.WriteInteger(length, context.Encoding));
    }
}

class LPushCommand : ICommand
{
    private readonly string key;
    private readonly List<string> values;
    public LPushCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        values = args[1..].ToList();
    }

    public ValueTask<byte[]> Execute(RedisContext context)
    {
        int length = context.Database.LPush(key, values);
        if (length == -1)
        {
            return new ValueTask<byte[]>(RespWriter.WriteSimpleError($"{key} exists and is not list", context.Encoding));
        }
        return new ValueTask<byte[]>(RespWriter.WriteInteger(length, context.Encoding));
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

    public ValueTask<byte[]> Execute(RedisContext context)
    {
        List<string> values = context.Database.LRange(key, start, stop);
        Console.WriteLine($"values.Count: {values.Count}");
        List<byte> data = new();
        for (int i = 0; i < values.Count; i++)
        {
            data.AddRange(RespWriter.WriteBulkString(values[i], context.Encoding));
        }
        return new ValueTask<byte[]>(RespWriter.WriteArray(data.ToArray(), values.Count, context.Encoding));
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

    public ValueTask<byte[]> Execute(RedisContext context)
    {
        int length = context.Database.Length(key);
        return new ValueTask<byte[]>(RespWriter.WriteInteger(length, context.Encoding));
    }
}

class LPopCommand : ICommand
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

    public ValueTask<byte[]> Execute(RedisContext context)
    {
        List<string> values = context.Database.LPop(key, count);
        if (values.Count == 1)
        {
            return new ValueTask<byte[]>(RespWriter.WriteBulkString(values[0], context.Encoding));
        }

        var buffer = new ArrayBufferWriter<byte>();

        for (int i = 0; i < values.Count; i++)
        {
            byte[] bulk = RespWriter.WriteBulkString(values[i], context.Encoding);
            buffer.Write(bulk);
        }

        return new ValueTask<byte[]>(RespWriter.WriteArray(buffer.WrittenSpan.ToArray(), values.Count, context.Encoding));
    }
}

class BLPopCommand : ICommand
{
    private readonly string key;
    private readonly float waitTimeSeconds; //@TODO: float or int?
    public BLPopCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        bool parseWaitTimeSecondsSuccess = float.TryParse(args[1], out waitTimeSeconds);
        if (!parseWaitTimeSecondsSuccess)
        {
            throw new CommandParserException($"BLPop failed to parse {args[1]} to int");
        }
        Console.WriteLine($"Wait time {waitTimeSeconds}s");
    }

    public async ValueTask<byte[]> Execute(RedisContext context)
    {
        List<string> values = context.Database.LPop(key);

        if (values.Count == 0)
        {
            int waitTimeMs = (int)Math.Ceiling(waitTimeSeconds * 1000);
            values = await context.Database.BlopAsync(key, waitTimeMs);
            if (values.Count == 0)
            {
                return RespWriter.WriteArray(null, 2, context.Encoding);
            }
            
        }

        var buffer = new ArrayBufferWriter<byte>();
        
        byte[] keyBytes = RespWriter.WriteBulkString(key, context.Encoding);
        buffer.Write(keyBytes);

        byte[] valueBytes = RespWriter.WriteBulkString(values[0], context.Encoding);
        buffer.Write(valueBytes);

        return RespWriter.WriteArray(buffer.WrittenSpan.ToArray(), 2, context.Encoding);
    }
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
                    throw new CommandParserException("Command Bulk String cannot be null");
                return new string[]{ bulkString.Value };

            case RespArray array:
                if (array == null || array.Elements == null || array!.Elements.Count == 0)
                    throw new CommandParserException("Command array cannot be empty");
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
            throw new CommandParserException($"{commandName} requires at least ${commandInfo.MinArgs} argument(s)");
        }

        if (commandInfo.MaxArgs != -1 && args.Length > commandInfo.MaxArgs)
        {
            throw new CommandParserException($"{commandName} takes at most ${commandInfo.MaxArgs} argument(s)");
        }

        return commandInfo.Factory(args);
    }
}