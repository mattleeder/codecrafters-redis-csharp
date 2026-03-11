namespace RedisClone;

// @TODO: need to inherit from stream and pass through
// @TODO: fill buffer in background instead of waiting for calls
class SimpleBufferedStream
{
    private readonly Stream stream;
    private readonly byte[] buffer;
    private int readHead = 0;
    private int byteCount = 0;

    public SimpleBufferedStream(Stream stream, int bufferSize)
    {
        this.stream = stream;
        this.buffer = new byte[bufferSize];
    }

    private int BytesLeft()
    {
        return byteCount - readHead;
    }

    private async Task<int> FillBuffer()
    {
        byteCount = await stream.ReadAsync(buffer);        
        readHead = 0;
        return byteCount;
    }

    public async Task<int> ReadByteAsync()
    {
        if (readHead >= byteCount)
            await FillBuffer();
            // End of stream
            if (byteCount == 0) 
                return -1; 


        return buffer[readHead++];
    }
}