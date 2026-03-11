namespace RedisClone;

interface ICommand
{
    string Execute();
}

class CommandRegistryException : Exception
{
    public CommandRegistryException(string message) : base(message) {}
}

static class CommandRegistry
{
    private static readonly Dictionary<string, Func<List<string>, ICommand>> registry = new(StringComparer.OrdinalIgnoreCase)
    {
        {"PING", args => new PingCommand(args) },
        {"ECHO", args => new EchoCommand(args) }
    };

    public static ICommand Create(string commandName, List<string> args)
    {
        if (!registry.TryGetValue(commandName, out var factory) || factory == null)
            throw new CommandRegistryException($"Unknown command: {commandName}");

        return factory(args);
    }
}

class PingCommand : ICommand
{
    private readonly List<string> args;
    public PingCommand(List<string> args)
    {
        this.args = args;
    }
    public string Execute()
    {
        return "+PONG\r\n";
    }
}

class EchoCommand : ICommand
{
    private readonly List<string> args;
    public EchoCommand(List<string> args)
    {
        this.args = args;
    }
    public string Execute()
    {
        if (args.Count < 1) throw new CommandParserException("ECHO requires 1 argument.");
        return "$" + args[0].Length + "\r\n" + args[0] + "\r\n";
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

    private static List<string> ExtractTokens(RespValue respValue)
    {
        switch(respValue)
        {
            case RespSimpleString simpleString:
                return new List<string>{ simpleString.Value };

            case RespInteger respInteger:
                return new List<string>{ ConvertToString(respInteger) };

            case RespBulkString bulkString:
                return new List<string>{ bulkString.Value };

            case RespArray array:
                if (array.Elements.Count == 0) throw new CommandParserException("Command array cannot be empty");
                return array.Elements.Select(ConvertToString).ToList();

            default:
                throw new CommandParserException($"Unsupported argument type {respValue.GetType()}");

        }

    }

    public static ICommand Parse(RespValue respValue)
    {
        List<string> tokens = ExtractTokens(respValue);
        string command = tokens[0];
        List<string> args = tokens.Skip(1).ToList();
        return CommandRegistry.Create(command, args);
    }
}