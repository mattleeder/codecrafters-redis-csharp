using System.Buffers;
using System.Numerics;

namespace RedisClone;

delegate ResponseWriter ResponseWriterFactory();

class ResponseWriter
{
    private readonly RespWriter respWriter;
    private readonly ArrayBufferWriter<byte> buffer = new();

    public ResponseWriter(RespWriter respWriter)
    {
        this.respWriter = respWriter;
    }
    public void WriteSimpleString(string value) => respWriter.WriteSimpleString(value, buffer);
    public void WriteSimpleError(string value) => respWriter.WriteSimpleError(value, buffer);
    public void WriteInteger(long value) => respWriter.WriteInteger(value, buffer);
    public void WriteBulkString(string? value) => respWriter.WriteBulkString(value, buffer);
    public void WriteArrayHeader(int numElements) => respWriter.WriteArrayHeader(numElements, buffer);
    public void WriteNull() => respWriter.WriteNull(buffer);
    public void WriteBoolean(bool value) => respWriter.WriteBoolean(value, buffer);
    public void WriteDouble(double value) => respWriter.WriteDouble(value, buffer);
    public void WriteBigNumber(BigInteger value) => respWriter.WriteBigNumber(value, buffer);
    public void WriteBulkError(string value) => respWriter.WriteBulkError(value, buffer);
    public void WriteVerbatimString(string value, string valueType) => respWriter.WriteVerbatimString(value, valueType, buffer);
    public void WriteValue(RespValue respValue) => respWriter.WriteValue(respValue, buffer);
    public void WriteRDB(byte[] rdbFile) => respWriter.WriteRDB(rdbFile, buffer);
    public void WriteBytes(byte[] bytes) => buffer.Write(bytes);
    public byte[] GetBytes() => buffer.WrittenSpan.ToArray();
    public ReadOnlyMemory<byte> WrittenMemory() => buffer.WrittenMemory;
    public ReadOnlySpan<byte> WrittenSpan() => buffer.WrittenSpan;
    public byte[] Flush()
    {
        byte[] data = buffer.WrittenSpan.ToArray();
        Clear();
        return data;
    }
    public void Clear() => buffer.Clear();
}
