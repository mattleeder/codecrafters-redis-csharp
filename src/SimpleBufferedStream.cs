using System.Buffers;

namespace RedisClone;

class SimpleBufferedStream
{
    private readonly Stream stream;
    private byte[] activeBuffer;
    private byte[] prefetchBuffer;
    private int readHead = 0;
    private int byteCount = 0;
    private Task<int> prefetchTask;
    public SimpleBufferedStream(Stream stream, int bufferSize)
    {
        this.stream = stream;
        this.activeBuffer = new byte[bufferSize];
        this.prefetchBuffer = new byte[bufferSize];
        // Start prefetching immediately
        prefetchTask = stream.ReadAsync(prefetchBuffer).AsTask();
    }

    private async Task<int> FillBuffer()
    {
        // Wait for prefetch task to complete
        byteCount = await prefetchTask;        
        readHead = 0;

        // Swap the buffers
        (activeBuffer, prefetchBuffer) = (prefetchBuffer, activeBuffer);        

        // Start next prefetch
        prefetchTask = stream.ReadAsync(prefetchBuffer).AsTask();
        
        return byteCount;
    }

    public async Task<bool> ReadUntilByte(IBufferWriter<byte> writer, byte terminator)
    {
        int startPosition = readHead;
        int currentByte;
        while (true)
        {
            if (readHead >= byteCount)
            {
                // Write current bytes into writer
                writer.Write(activeBuffer.AsSpan()[startPosition..readHead]);
                await FillBuffer();
                if (byteCount == 0)
                {
                    return false;
                }
                startPosition = readHead;
            }

            currentByte = activeBuffer[readHead++];
            // Shouldnt read \n without \r
            if (currentByte == terminator)
            {
                writer.Write(activeBuffer.AsSpan()[startPosition..readHead]);
                return true;
            }
        }
    }

    public async Task<bool> ReadUntilCRLFStrict(IBufferWriter<byte> writer)
    {
        // Cannot contain \n or \r by themselves
        // Used for Simple Strings as they cant contain \n or \r
        // Return true on successful read, false otherwise
        int startPosition = readHead;
        int currentByte;
        while (true)
        {
            if (readHead >= byteCount)
            {
                // Write current bytes into writer
                writer.Write(activeBuffer.AsSpan()[startPosition..readHead]);
                await FillBuffer();
                if (byteCount == 0)
                {
                    return false;
                }
                startPosition = readHead;
            }

            currentByte = activeBuffer[readHead++];
            // Shouldnt read \n without \r
            if (currentByte == '\n')
            {
                return false;
            }

            if (currentByte == '\r')
            {
                // Write up to \r into buffer
                writer.Write(activeBuffer.AsSpan()[startPosition..(readHead-1)]);

                // Read 1 more byte
                int nextByte = await ReadByteAsync();
                if (nextByte != '\n')
                {
                    return false;
                }
                return true;
            }
        }
    }

    public async Task<bool> ReadNBytes(int numBytes, IBufferWriter<byte> writer)
    {
        // Return true if bytes were written successfully
        while (numBytes > 0)
        {
            // If buffer empty, fill it
            if (readHead >= byteCount)
            {
                await FillBuffer();
                if (byteCount == 0)
                {
                    return false;
                }
            }

            // Read as many bytes as we can
            int numBytesToRead = Math.Min(numBytes, byteCount - readHead);
            writer.Write(activeBuffer.AsSpan()[readHead..(readHead + numBytesToRead)]);
            
            readHead += numBytesToRead;
            numBytes -= numBytesToRead;
        }

        return true;
    }

    public async Task<int> PeekByteAsync()
    {
        // Should not be called concurrently
        // Should only be used with a single reader
        if (readHead >= byteCount)
        {
            await FillBuffer();
            // End of stream
            if (byteCount == 0)
            {
                return -1; 
            }
        }

        return activeBuffer[readHead];
    }

    public async Task<int> ReadByteAsync()
    {
        // Should not be called concurrently
        // Should only be used with a single reader
        if (readHead >= byteCount)
        {
            await FillBuffer();
            // End of stream
            if (byteCount == 0)
            {
                return -1; 
            }
        }

        return activeBuffer[readHead++];
    }
}