using System.Diagnostics.CodeAnalysis;
using System.Threading.Channels;

namespace RedisClone;

class SessionException : Exception
{
    public SessionException(string message) : base(message) {}
}
class SessionContext
{
    public bool IsTransactionActive { get; set; }
    public Stream RawStream { get; set; }
    public SimpleBufferedStream BufferedStream { get; set; }
    public ChannelWriter<PendingCommand> CommandChannel { get; set; }
    private readonly Queue<PendingCommand> transactionCommands;

    public SessionContext(Stream rawStream, SimpleBufferedStream bufferedStream, ChannelWriter<PendingCommand> channelWriter)
    {
        RawStream = rawStream;
        BufferedStream = bufferedStream;
        CommandChannel = channelWriter;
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
}