using System.Diagnostics.CodeAnalysis;
using System.Net;
using System.Text;

namespace RedisClone;

delegate SessionContextBuilder SessionContextFactory(
    IPEndPoint ipEndpoint,
    SimpleBufferedStream bufferedStream,
    CommandExecutor commandExecutor,
    ServerConfiguration serverConfiguration
);

class SessionContextBuilderException : Exception
{
    public SessionContextBuilderException(string message) : base(message) { }
}

class SessionContextBuilder
{
    private ResponseWriter responseWriter;
    private IPEndPoint ipEndPoint;
    private SimpleBufferedStream bufferedStream;
    private CommandExecutor commandExecutor;
    private CommandPropagator? commandPropagator;
    private ServerConfiguration serverConfiguration;

    public SessionContextBuilder(
        ResponseWriter responseWriter,
        IPEndPoint ipEndPoint,
        SimpleBufferedStream bufferedStream,
        CommandExecutor commandExecutor,
        ServerConfiguration serverConfiguration
    )
    {
        this.responseWriter = responseWriter;
        this.ipEndPoint = ipEndPoint;
        this.bufferedStream = bufferedStream;
        this.commandExecutor = commandExecutor;
        this.serverConfiguration = serverConfiguration;
    }

    public SessionContextBuilder WithCommandPropagator(CommandPropagator commandPropagator)
    {
        this.commandPropagator = commandPropagator;
        return this;
    }

    public SessionContext Build()
    {
        return new(
            ipEndPoint, 
            bufferedStream, 
            commandExecutor, 
            commandPropagator, 
            responseWriter, 
            serverConfiguration);
    }

    public static SessionContextFactory GetSessionContextFactory(ResponseWriterFactory responseWriterFactory)
    {
        return (ipEndpoint, bufferedStream, commandExecutor, serverConfiguration) =>
        {
            ResponseWriter responseWriter = responseWriterFactory();
            return new(responseWriter, ipEndpoint, bufferedStream, commandExecutor, serverConfiguration);
        };
    }
}

class SessionException : Exception
{
    public SessionException(string message) : base(message) {}
}
class SessionContext
{
    public IPEndPoint IPEndPoint { get; }
    public SimpleBufferedStream BufferedStream { get; }
    public Stream UnderlyingStream { get; }
    public CommandExecutor CommandExecutor { get; }
    public CommandPropagator? CommandPropagator { get; }
    public ResponseWriter ResponseWriter { get; }
    public ServerConfiguration ServerConfiguration { get; }
    public bool IsTransactionActive { get; private set; }
    private readonly Queue<PendingCommand> transactionCommands;
    public int TransactionQueueCount => transactionCommands.Count;

    public SessionContext(
        IPEndPoint ipEndPoint,
        SimpleBufferedStream bufferedStream, 
        CommandExecutor commandExecutor,
        CommandPropagator? commandPropagator,
        ResponseWriter responseWriter,
        ServerConfiguration serverConfiguration)
    {
        IPEndPoint = ipEndPoint;
        BufferedStream = bufferedStream;
        UnderlyingStream = BufferedStream.UnderlyingStream;
        CommandExecutor = commandExecutor;
        CommandPropagator = commandPropagator;
        ResponseWriter = responseWriter;
        ServerConfiguration = serverConfiguration;
        transactionCommands = new();
    }
    
    public void AddCommandToTransaction(PendingCommand command)
    {
        if (!IsTransactionActive)
        {
            throw new SessionException("Cannot add to transaction as not in transaction");
        }

        transactionCommands.Enqueue(command);
    }

    public bool GetNextTransactionCommand([NotNullWhen(true)] out PendingCommand? command)
    {
        return transactionCommands.TryDequeue(out command);
    }

    public void ClearTransactionQueue()
    {
        transactionCommands.Clear();
    }

    public bool StartTransaction()
    {
        if (IsTransactionActive)
        {
            return false;
        }

        IsTransactionActive = true;
        return true;
    }

    public bool EndTransaction()
    {
        if (!IsTransactionActive)
        {
            return false;
        }

        IsTransactionActive = false;
        return true;
    }
}