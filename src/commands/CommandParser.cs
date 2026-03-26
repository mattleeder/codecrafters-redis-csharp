namespace RedisClone;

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
                if (array.Elements == null || array!.Elements.Count == 0)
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

        if (args.Length > CompileTimeConfiguration.MaxCommandArgs)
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