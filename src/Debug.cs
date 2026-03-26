using System.Net.Sockets;
using Microsoft.Extensions.Logging;

namespace RedisClone;

interface IStreamFactory
{
    Stream CreateStream(NetworkStream stream);
}

interface IDebugStream
{
    void PrintNewCapturedBytes();
}

class DebugStreamFactory : IStreamFactory
{
    private readonly ILogger<DebugNetworkStream> logger;

    public DebugStreamFactory(ILogger<DebugNetworkStream> logger)
    {
        this.logger = logger;
    }

    public Stream CreateStream(NetworkStream stream)
    {
        return new DebugNetworkStream(stream, logger);
    }
}

class PassthroughStreamFactory : IStreamFactory
{
    public Stream CreateStream(NetworkStream stream) => stream;
}

public class DebugNetworkStream : Stream, IDebugStream
{
    private readonly ILogger<DebugNetworkStream> logger;
    private readonly NetworkStream networkStream;
    private readonly MemoryStream memoryStream;
    private long printCursor = 0;
    private int readHead = 0;

    protected override void Dispose(bool disposing)
    {
        if (disposing)
        {
            memoryStream.Dispose();
        }
        base.Dispose(disposing);
    }

    private int ReadFromNetwork(int minBytes = 0)
    {
        const int bufferSize = CompileTimeConfiguration.DebugNetworkStreamBufferSize;
        byte[] buffer = new byte[bufferSize];
        int totalRead = 0;

        memoryStream.Position = memoryStream.Length;

        // Read all available data
        // If minBytes requested, block until at least minBytes read or until stream ends
        while (networkStream.DataAvailable ||  totalRead < minBytes)
        {
            int bytesRead = networkStream.Read(buffer, 0, buffer.Length); // Blocking
            if (bytesRead == 0)
            {
                break; // End of stream
            }
            memoryStream.Write(buffer, 0, bytesRead);
            totalRead += bytesRead;
        }

        return totalRead;
    }

    public DebugNetworkStream(NetworkStream networkStream, ILogger<DebugNetworkStream> logger)
    {
        this.logger = logger;
        this.networkStream = networkStream;
        this.memoryStream = new();
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        // First, try to serve bytes already in memoryStream
        memoryStream.Position = readHead;
        int bytesRead = memoryStream.Read(buffer, offset, count);

        // If memoryStream is empty, block until at least one byte read from the network
        if (bytesRead == 0)
        {
            ReadFromNetwork(minBytes: 1);
            memoryStream.Position = readHead;
            bytesRead = memoryStream.Read(buffer, offset, count);
        }

        readHead += bytesRead;

        return bytesRead;
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        networkStream.Write(buffer, offset, count);
    }

    public void PrintAllCapturedBytes()
    {
        byte[] data = memoryStream.ToArray();
        logger.LogInformation("Stream: ");
        logger.LogInformation("{Data}", System.Text.Encoding.UTF8.GetString(data));
        logger.LogInformation("END");
    }

    public void PrintNewCapturedBytes()
    {
        long newBytes = memoryStream.Length - printCursor;
        if (newBytes <= 0)
        {
            // No new bytes
            return;
        }
        byte[] data = new byte[newBytes];

        memoryStream.Position = printCursor;
        memoryStream.ReadExactly(data);

        logger.LogInformation("Stream: ");
        logger.LogInformation("{Data}", System.Text.Encoding.UTF8.GetString(data));
        logger.LogInformation("END");

        printCursor += newBytes;
    }

    public bool DataAvailable => readHead < memoryStream.Length;

    public override void Flush()
    {
        networkStream.Flush();
    }

    public override void SetLength(long value)
    {
        networkStream.SetLength(value);
    }

    public override long Seek(long offset, SeekOrigin origin)
    {
        return networkStream.Seek(offset, origin);
    }

    public override long Position
    {
        get { return networkStream.Position; }
        set { throw new NotSupportedException("Cannot set position"); }
    }
    public override bool CanWrite => networkStream.CanWrite;
    public override bool CanRead => networkStream.CanRead;
    public override bool CanSeek => networkStream.CanSeek;
    public override long Length => networkStream.Length;

}