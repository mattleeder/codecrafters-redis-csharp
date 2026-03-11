using System.Net.Sockets;
using System.Threading.Tasks;

namespace RedisClone;

public class DebugNetworkStream : Stream
{
    private NetworkStream networkStream;
    private MemoryStream memoryStream;
    private long printCursor = 0;
    private int readHead = 0;
    
    public DebugNetworkStream(NetworkStream networkStream)
    {
        this.networkStream = networkStream;
        this.memoryStream = new();
        ReadFromNetwork();
    }

    private int ReadFromNetwork(int minBytes = 0)
    {
        const int bufferSize = Configuration.DebugNetworkStreamBufferSize;
        byte[] buffer = new byte[bufferSize];
        int totalRead = 0;

        // Read all available bytes
        memoryStream.Position = memoryStream.Length;
        while (networkStream.DataAvailable)
        {
            int bytesRead = networkStream.Read(buffer, 0, buffer.Length);
            if (bytesRead == 0) return 0; // End of stream
            memoryStream.Write(buffer, 0, bytesRead);
            totalRead += bytesRead;
        }

        // If minBytes requested, block until at least one byte
        if (minBytes > 0 && totalRead < minBytes)
        {
            int bytesRead = networkStream.Read(buffer, 0, buffer.Length);
            memoryStream.Write(buffer, 0, bytesRead);
            totalRead += bytesRead;
        }

        return totalRead;
    }

    private async Task<int> ReadFromNetworkAsync(int minBytes = 0)
    {
        const int bufferSize = Configuration.DebugNetworkStreamBufferSize;
        byte[] buffer = new byte[bufferSize];
        int totalRead = 0;

        // Read all available bytes
        memoryStream.Position = memoryStream.Length;
        while (networkStream.DataAvailable)
        {
            int bytesRead = await networkStream.ReadAsync(buffer);
            if (bytesRead == 0) return 0; // End of stream
            await memoryStream.WriteAsync(buffer.AsMemory(0, bytesRead));
            totalRead += bytesRead;
        }

        // If minBytes requested, block until at least one byte
        if (minBytes > 0 && totalRead < minBytes)
        {
            int bytesRead = await networkStream.ReadAsync(buffer);
            await memoryStream.WriteAsync(buffer.AsMemory(0, bytesRead));
            totalRead += bytesRead;
        }

        return totalRead;
    }

    public override int Read(byte[] buffer, int offset, int count)
    {
        // First, try to serve bytes already in memoryStream
        memoryStream.Position = readHead;
        int bytesRead = memoryStream.Read(buffer, offset, count);

        // If memoryStream is empty, read at least one byte from the network
        if (bytesRead == 0)
        {
            ReadFromNetwork(minBytes: 1);
            bytesRead = memoryStream.Read(buffer, offset, count);
        }

        readHead += bytesRead;

        return bytesRead;
    }

    public new async Task<int> ReadAsync(byte[] buffer, int offset, int count)
    {
        // First, try to serve bytes already in memoryStream
        memoryStream.Position = readHead;
        int bytesRead = await memoryStream.ReadAsync(buffer.AsMemory(offset, count));

        // If memoryStream is empty, read at least one byte from the network
        if (bytesRead == 0)
        {
            await ReadFromNetworkAsync(minBytes: 1);
            bytesRead = await memoryStream.ReadAsync(buffer.AsMemory(offset, count));
        }

        readHead += bytesRead;

        return bytesRead;
    }

    public override int ReadByte()
    {
        memoryStream.Position = readHead++;
        return memoryStream.ReadByte();
    }

    public override void Write(byte[] buffer, int offset, int count)
    {
        networkStream.Write(buffer, offset, count);
    }

    public void PrintAllCapturedBytes()
    {
        byte[] data = memoryStream.ToArray();
        Console.WriteLine("Stream: ");
        Console.WriteLine(System.Text.Encoding.UTF8.GetString(data));
        Console.WriteLine("END");
    }

    public void PrintNewCapturedBytes()
    {
        long newBytes = memoryStream.Length - printCursor;
        if (newBytes <= 0)
        {
            // Console.WriteLine("No new bytes.");
            return;
        }
        byte[] data = new byte[newBytes];

        memoryStream.Position = printCursor;
        memoryStream.ReadExactly(data);

        Console.WriteLine("Stream: ");
        Console.WriteLine(System.Text.Encoding.UTF8.GetString(data));
        Console.WriteLine("END");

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
        set { }
    }
    public override bool CanWrite => networkStream.CanWrite;
    public override bool CanRead => networkStream.CanRead;
    public override bool CanSeek => networkStream.CanSeek;
    public override long Length => networkStream.Length;

}