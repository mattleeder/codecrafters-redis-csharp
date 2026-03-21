using System.Buffers;

namespace RedisClone;

class RDBReaderException : Exception
{
    public RDBReaderException(string message) : base(message) {}
}
static class RDBReader
{
    private static async Task<int> ReadLength(SimpleBufferedStream stream)
    {
        int currentByte = await stream.ReadByteAsync();
        if ((char)currentByte != '$')
        {
            throw new RDBReaderException($"Expected '$' got {(char)currentByte}");
        }

        ArrayBufferWriter<byte> writer = new();

        bool readSuccess = await stream.ReadUntilCRLFStrict(writer);

        if (!readSuccess)
        {
            throw new RDBReaderException("Unterminated length");
        }

        if (!int.TryParse(writer.WrittenSpan.ToArray(), out int value)) 
        {
            throw new RespReaderException($"Invalid integer: {writer.WrittenSpan.ToArray()}");
        }

        return value;
    }
    // public static async Task<bool> ReadUntilEof(SimpleBufferedStream stream, ArrayBufferWriter<byte> writer)
    // {
    //     return await stream.ReadUntilByte(writer, RDBConstants.Eof[0]);
    // }

    public static async Task ReadRDB(SimpleBufferedStream stream, ArrayBufferWriter<byte> writer)
    {
        int lengthOfFile = await ReadLength(stream);
        bool result = await stream.ReadNBytes(lengthOfFile, writer);
        if (!result)
        {
            throw new RDBReaderException("Could not read all bytes of RDB file");
        }
    }
}