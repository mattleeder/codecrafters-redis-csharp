using System.Buffers;

namespace RedisClone;

// SimpleBufferedStream does not own the stream and should not be
// responsible for disposing it
class SimpleBufferedStream
{
    public Stream UnderlyingStream { get; init; }
    private byte[] activeBuffer;
    private byte[] prefetchBuffer;
    private int readHead = 0;
    private int byteCount = 0;
    private Task<int> prefetchTask;

    private async Task<int> FillBuffer()
    {
        // Wait for prefetch task to complete
        byteCount = await prefetchTask;        
        readHead = 0;

        // Swap the buffers
        (activeBuffer, prefetchBuffer) = (prefetchBuffer, activeBuffer);        

        // Start next prefetch
        prefetchTask = UnderlyingStream.ReadAsync(prefetchBuffer).AsTask();
        
        return byteCount;
    }

    public SimpleBufferedStream(Stream stream, int bufferSize)
    {
        this.UnderlyingStream = stream;
        this.activeBuffer = new byte[bufferSize];
        this.prefetchBuffer = new byte[bufferSize];
        // Start prefetching immediately
        prefetchTask = stream.ReadAsync(prefetchBuffer).AsTask();
    }

    public async Task<bool> ReadUntilByte(IBufferWriter<byte> writer, byte terminator)
    {
        int startPosition = readHead;
        while (true)
        {
            if (readHead >= byteCount)
            {
                // Write current bytes into writer
                writer.Write(activeBuffer.AsSpan(startPosition, readHead - startPosition));
                if (await FillBuffer() == 0)
                {
                    return false;
                }
                startPosition = readHead;
            }

            if (activeBuffer[readHead++] == terminator)
            {
                writer.Write(activeBuffer.AsSpan()[startPosition..readHead]);
                return true;
            }
        }
    }

    // The maxBytes overloads could be rolled into the original functions using
    // a default of maxBytes = int.MaxValue, but I'd prefer to keep them separate
    // for now
    public async Task<bool> ReadUntilByte(IBufferWriter<byte> writer, byte terminator, int maxBytes)
    {
        // @TODO: can we avoid checking after every byte?     
        int startPosition = readHead;
        while (maxBytes > 0)
        {
            if (readHead >= byteCount)
            {
                // Write current bytes into writer
                writer.Write(activeBuffer.AsSpan(startPosition, readHead - startPosition));
                if (await FillBuffer() == 0)
                {
                    return false;
                }
                startPosition = readHead;
            }

            if (activeBuffer[readHead++] == terminator)
            {
                writer.Write(activeBuffer.AsSpan()[startPosition..readHead]);
                return true;
            }

            maxBytes--;
        }

        return false;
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
                writer.Write(activeBuffer.AsSpan(startPosition, readHead - startPosition));
                if (await FillBuffer() == 0)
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
                writer.Write(activeBuffer.AsSpan(startPosition, readHead - startPosition - 1));

                // Read 1 more byte
                if (await ReadByteAsync() != '\n')
                {
                    return false;
                }
                return true;
            }
        }
    }

    public async Task<bool> ReadUntilCRLFStrict(IBufferWriter<byte> writer, int maxBytes)
    {
        // Cannot contain \n or \r by themselves
        // Used for Simple Strings as they cant contain \n or \r
        // Return true on successful read, false otherwise
        int startPosition = readHead;
        int currentByte;
        while (maxBytes > 0)
        {
            if (readHead >= byteCount)
            {
                // Write current bytes into writer
                writer.Write(activeBuffer.AsSpan(startPosition, readHead - startPosition));
                if (await FillBuffer() == 0)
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
                writer.Write(activeBuffer.AsSpan(startPosition, readHead - startPosition - 1));

                // Read 1 more byte
                if (await ReadByteAsync() != '\n')
                {
                    return false;
                }
                return true;
            }

            maxBytes--;
        }

        return false;
    }

    public async Task<bool> ReadNBytes(int numBytes, IBufferWriter<byte> writer)
    {
        // Return true if bytes were written successfully
        while (numBytes > 0)
        {
            // If buffer empty, fill it
            if (readHead >= byteCount)
            {
                if (await FillBuffer() == 0)
                {
                    return false;
                }
            }

            // Read as many bytes as we can
            int numBytesToRead = Math.Min(numBytes, byteCount - readHead);
            writer.Write(activeBuffer.AsSpan(readHead, numBytesToRead));
            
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
            // End of stream
            if (await FillBuffer() == 0)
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
            // End of stream
            if (await FillBuffer() == 0)
            {
                return -1; 
            }
        }

        return activeBuffer[readHead++];
    }
}