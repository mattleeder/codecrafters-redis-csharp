using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Threading.Channels;

namespace RedisClone;

class SessionException : Exception
{
    public SessionException(string message) : base(message) {}
}
class SessionContext
{
    public Stream RawStream { get; }
    public SimpleBufferedStream BufferedStream { get; }
    public ChannelWriter<PendingCommand> CommandChannel { get; }
    public Encoding Encoding { get; }
    public bool IsTransactionActive => isTransactionActive;
    private bool isTransactionActive = false;
    private readonly Queue<PendingCommand> transactionCommands;

    public static Func<Stream, SimpleBufferedStream, ChannelWriter<PendingCommand>, SessionContext> Factory(Encoding encoding)
    {
        return (stream, bufferedStream, writer) => new SessionContext(stream, bufferedStream, writer, encoding);
    }

    public SessionContext(Stream rawStream, SimpleBufferedStream bufferedStream, ChannelWriter<PendingCommand> channelWriter, Encoding encoding)
    {
        RawStream = rawStream;
        BufferedStream = bufferedStream;
        CommandChannel = channelWriter;
        Encoding = encoding;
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

    public int TransactionQueueCount()
    {
        return transactionCommands.Count;
    }

    public void ClearTransactionQueue()
    {
        transactionCommands.Clear();
    }

    public bool StartTransaction()
    {
        if (isTransactionActive)
        {
            return false;
        }

        isTransactionActive = true;
        return true;
    }

    public bool EndTransaction()
    {
        if (!isTransactionActive)
        {
            return false;
        }

        isTransactionActive = false;
        return true;
    }
}