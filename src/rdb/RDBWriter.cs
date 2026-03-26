using System.Buffers;
using System.Text;

namespace RedisClone;

static class RDBConstants
{
    public static readonly Encoding Encoding = Encoding.ASCII;
    public static readonly byte[] MagicString = Encoding.GetBytes("REDIS");
    public static readonly byte[] VersionNumber = Encoding.GetBytes("0003");
    public static readonly byte[] Eof = new byte[1]{ 0xFF };
    public static readonly byte[] SelectDb = new byte[1]{ 0xFE };
    public static readonly byte[] ExpireTime = new byte[1]{ 0xFD };
    public static readonly byte[] ExpireTimeMs = new byte[1]{ 0xFC };
    public static readonly byte[] ResizeDb = new byte[1]{ 0xFB };
    public static readonly byte[] Aux = new byte[1]{ 0xFA };
}
static class RDBWriter
{
    public static void WriteMagicString(IBufferWriter<byte> writer)
    {
        writer.Write(RDBConstants.MagicString);
    }

    public static void WriteVersionNumber(IBufferWriter<byte> writer)
    {
        writer.Write(RDBConstants.VersionNumber);
    }

    public static void WriteEOF(IBufferWriter<byte> writer)
    {
        writer.Write(RDBConstants.Eof);
    }
}