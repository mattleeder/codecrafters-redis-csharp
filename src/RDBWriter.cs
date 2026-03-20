using System.Buffers;
using System.Text;

namespace RedisClone;

static class RDBWriter
{
    private static readonly Encoding encoding = Encoding.ASCII;
    private static readonly byte[] magicString = encoding.GetBytes("REDIS");
    private static readonly byte[] versionNumber = encoding.GetBytes("0003");
    private static readonly byte[] eof = new byte[1]{ 0xFF };
    private static readonly byte[] selectDb = new byte[1]{ 0xFE };
    private static readonly byte[] expireTime = new byte[1]{ 0xFD };
    private static readonly byte[] expireTimeMs = new byte[1]{ 0xFC };
    private static readonly byte[] resizeDb = new byte[1]{ 0xFB };
    private static readonly byte[] aux = new byte[1]{ 0xFA };
    
    public static void WriteMagicString(IBufferWriter<byte> writer)
    {
        writer.Write(magicString);
    }

    public static void WriteVersionNumber(IBufferWriter<byte> writer)
    {
        writer.Write(versionNumber);
    }

    public static void WriteEOF(IBufferWriter<byte> writer)
    {
        writer.Write(eof);
    }
}