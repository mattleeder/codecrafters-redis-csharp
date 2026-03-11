namespace RedisClone;

interface ICommand
{
    byte[] Execute(RedisContext context);
}

class CommandRegistryException : Exception
{
    public CommandRegistryException(string message) : base(message) {}
}

static class CommandRegistry
{
    private static readonly Dictionary<string, Func<string[], ICommand>> registry = new(StringComparer.OrdinalIgnoreCase)
    {
        {"PING", args => new PingCommand(args) },
        {"ECHO", args => new EchoCommand(args) },
        {"SET",  args => new SetCommand(args) },
        {"GET",  args => new GetCommand(args) }
    };

    public static ICommand Create(string commandName, string[] args)
    {
        if (!registry.TryGetValue(commandName, out var factory) || factory == null)
            throw new CommandRegistryException($"Unknown command: {commandName}");

        return factory(args);
    }
}

class PingCommand : ICommand
{
    public PingCommand(string[] args)
    {
        if (args.Length != 0) throw new CommandParserException("PING takes no arguments.");
    }
    public byte[] Execute(RedisContext context)
    {
        return RespWriter.WriteSimpleString("PONG", context.Encoding);
    }
}

class EchoCommand : ICommand
{
    private readonly string[] args;
    public EchoCommand(string[] args)
    {
        if (args.Length != 1) throw new CommandParserException("ECHO requires 1 argument.");
        this.args = args;
    }
    public byte[] Execute(RedisContext context)
    {
        return RespWriter.WriteBulkString(args[0], context.Encoding);
    }
}

class SetCommand : ICommand
{
    private readonly string[] args;
    public SetCommand(string[] args)
    {
        if (args.Length != 2) throw new CommandParserException("SET requires 2 arguments.");
        this.args = args;
    }
    public byte[] Execute(RedisContext context)
    {
        string key = args[0];
        string value = args[1];
        context.Database.Set(key, value);
        return RespWriter.WriteSimpleString("OK", context.Encoding);
    }
}

class GetCommand : ICommand
{
    private readonly string[] args;
    public GetCommand(string[] args)
    {
        if (args.Length != 1) throw new CommandParserException("GET requires 1 argument.");
        this.args = args;
    }
    public byte[] Execute(RedisContext context)
    {
        string key = args[0];
        context.Database.TryGet(key, out string? value);
        if (value == null)
            return RespWriter.WriteBulkString(null, context.Encoding); // Null bulk
        return RespWriter.WriteSimpleString("OK", context.Encoding);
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
                return new string[]{ bulkString.Value };

            case RespArray array:
                if (array.Elements.Count == 0) throw new CommandParserException("Command array cannot be empty");
                return array.Elements.Select(ConvertToString).ToArray();

            default:
                throw new CommandParserException($"Unsupported argument type {respValue.GetType()}");

        }

    }

    public static ICommand Parse(RespValue respValue)
    {
        string[] tokens = ExtractTokens(respValue);
        string command = tokens[0];
        string[] args = tokens[1..];
        return CommandRegistry.Create(command, args);
    }
}