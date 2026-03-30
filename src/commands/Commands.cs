using System.Buffers;
using System.CommandLine;

namespace RedisClone;

interface ICommand { }
interface IExecutableCommand : ICommand
{
    void Execute(DatabaseContext context, ResponseWriter writer);
}


interface IWrites : IExecutableCommand { }

interface IBlockingCommand : IExecutableCommand
{
    string[] BlockingKeys { get; }
    // MaxBlockTime is 2147483647ms which is ~600hrs
    // @TODO: Consider making this nullable with null indicating blocks forever
    int WaitTimeMs { get; }
    bool IsBlocked(DatabaseContext context);
    void OnExpiry(DatabaseContext context, ResponseWriter writer); // Writes response when timer expires
}

interface IWakesBlockedCommands : IExecutableCommand
{
    string[] WakingKeys { get; }
}

interface ISessionCommand : ICommand
{
    // Session Commands are never sent to the command executor and will throw an exception if they are
    // they may however dispatch commands to the executor see ExecCommand
    ValueTask ExecuteOnSession(SessionContext session);
}

interface IExecutorCommand : ICommand
{
    // These are commands that take in the executor itself to change its state e.g. AddReplicaCommand
    // Return false if the command will resolve the TCS itself (e.g. WAIT)
    ValueTask<bool> ExecuteOnExecutor(CommandExecutor executor, ResponseWriter writer, PendingCommand pendingCommand);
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
            SetCommand.ValidFlags,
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
            XReadCommand.ValidFlags,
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
        )},

        {"WAIT", new (
            "WAIT",
            2,
            2,
            null,
            args => new WaitCommand(args)
        )}
    };

    public static CommandInfo GetCommandInfo(string commandName)
    {
        if (!registry.TryGetValue(commandName, out CommandInfo? commandInfo) || commandInfo == null)
        {
            throw new CommandParserException($"Unknown command: '{commandName}'");
        }

        return commandInfo;
    }
}

record CommandInfo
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

class PingCommand : IExecutableCommand
{
    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        writer.WriteSimpleString("PONG");
    }
}

class EchoCommand : IExecutableCommand
{
    private readonly string message;
    
    public EchoCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        message = args[0];
    }
    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        writer.WriteBulkString(message);
    }
}

class SetCommand : IExecutableCommand, IWrites
{
    private readonly string key;
    private readonly string value;
    private readonly int? px = null;
    public static readonly CommandFlag[] ValidFlags = new CommandFlag[] {new("PX", 1)};

    public SetCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
        value = args[1];

        // Parse flags
        FlagParser parsedFlags = new(args[2..], ValidFlags);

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
    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        DateTimeOffset? expiryTime = px != null
            ? DateTimeOffset.UtcNow.AddMilliseconds(px.Value)
            : null;

        context.Database.Set(key, value, expiryTime);
        writer.WriteSimpleString("OK");
    }
}

class GetCommand : IExecutableCommand
{
    private readonly string key;
    public GetCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory Args
        key = args[0];
    }
    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        context.Database.TryGetString(key, out RedisString? value);
        if (value == null)
        {
            writer.WriteBulkString(null); // Null bulk
            return;
        }
        writer.WriteBulkString(value.Value);
    }
}

class TypeCommand : IExecutableCommand
{
    private readonly string key;

    public TypeCommand(string[] args)
    {
        // Length must be checked before calling
        // Mandatory args
        key = args[0];
    }

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        writer.WriteSimpleString(context.Database.Type(key));
    }
}

class IncrCommand : IExecutableCommand, IWrites
{
    private readonly string key;
    public IncrCommand(string[] args)
    {
        key = args[0];
    }

    public void Execute(DatabaseContext context, ResponseWriter writer)
    {
        IncrResult result = context.Database.Incr(key);

        if (result is not IncrSuccess success)
        {
            writer.WriteSimpleError("ERR value is not an integer or out of range");
            return;
        }

        writer.WriteInteger(success.Value);
    }
}