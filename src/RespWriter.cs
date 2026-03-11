using System.Numerics;
using System.Text;

namespace RedisClone;

class RespWriterException : Exception
{
    public RespWriterException(string message) : base(message) {}
}

// @TODO: Static is fine for now the below are arguments for switching to instanced
// Could use a constructor to pass encoding
// Could have reusable buffers
static class RespWriter
{
    public static byte[] WriteSimpleString(string value, Encoding encoding)
    {
        // +<value>\r\n
        string respString = "+" + value + "\r\n";
        return encoding.GetBytes(respString);
    }

    public static byte[] WriteSimpleError(string value, Encoding encoding)
    {
        // -Error message\r\n
        string respString = "-" + value + "\r\n";
        return encoding.GetBytes(respString);
    }

    public static byte[] WriteInteger(long value, Encoding encoding)
    {
        // :[<+|->]<value>\r\n
        string respString = ":" + value.ToString() + "\r\n";
        return encoding.GetBytes(respString);
    }

    public static byte[] WriteBulkString(string? value, Encoding encoding)
    {
        if (value == null)
            return encoding.GetBytes("$-1\r\n");

        byte[] data = encoding.GetBytes(value);
        byte[] header = encoding.GetBytes($"${data.Length}\r\n");
        byte[] trailer = encoding.GetBytes("\r\n");

        // Allocate result
        byte[] result = new byte[header.Length + data.Length + trailer.Length];
        int offset = 0;

        Buffer.BlockCopy(header, 0, result, offset, header.Length);
        offset += header.Length;

        Buffer.BlockCopy(data, 0, result, offset, data.Length);
        offset += data.Length;

        Buffer.BlockCopy(trailer, 0, result, offset, trailer.Length);

        return result;
    }

    public static byte[] WriteArray(byte[]? data, Encoding encoding)
    {
        // *<number-of-elements>\r\n<element-1>...<element-n>
        if (data == null)
            return encoding.GetBytes("*-1\r\n");

        byte[] header = encoding.GetBytes($"*{data.Length}\r\n");
        byte[] trailer = encoding.GetBytes("\r\n");

        // Allocate result
        byte[] result = new byte[header.Length + data.Length + trailer.Length];
        int offset = 0;

        Buffer.BlockCopy(header, 0, result, offset, header.Length);
        offset += header.Length;

        Buffer.BlockCopy(data, 0, result, offset, data.Length);
        offset += data.Length;

        Buffer.BlockCopy(trailer, 0, result, offset, trailer.Length);

        return result;
    }

    public static byte[] WriteNull(Encoding encoding)
    {
        string respString = "_\r\n";
        return encoding.GetBytes(respString);
    }

    public static byte[] WriteBoolean(bool value, Encoding encoding)
    {
        // #<t|f>\r\n
        string respString = value 
        ? "#t\r\n" 
        : "#f\r\n";

        return encoding.GetBytes(respString);
    }

    public static byte[] WriteDouble(double value, Encoding encoding)
    {
        // ,[<+|->]<integral>[.<fractional>][<E|e>[sign]<exponent>]\r\n
        throw new NotImplementedException("RespWriter.WriteDouble is not implemented.");
    }

    public static byte[] WriteBigNumber(BigInteger value, Encoding encoding)
    {
        // ([+|-]<number>\r\n
        string respString = $"({value}\r\n";
        return encoding.GetBytes(respString);
    }

    public static byte[] WriteBulkError(string value, Encoding encoding)
    {
        // !<length>\r\n<error>\r\n
        string respString = $"!{value.Length}\r\n{value}\r\n";
        return encoding.GetBytes(respString);
    }

    public static byte[] WriteVerbatimString(string value, string valueType, Encoding encoding)
    {
        // =<length>\r\n<encoding>:<data>\r\n
        byte[] typeData = encoding.GetBytes($"{valueType}:");
        if (typeData.Length != 4)
            // We have added 1 byte with :
            throw new RespWriterException("Verbatim String valueType Length must be exactly 3 bytes.");

        byte[] data = encoding.GetBytes(value);
        int length = data.Length + typeData.Length;
        byte[] header = encoding.GetBytes($"={length}\r\n");
        byte[] trailer = encoding.GetBytes("\r\n");

        // Allocate result
        byte[] result = new byte[header.Length + typeData.Length + data.Length + trailer.Length];
        int offset = 0;

        Buffer.BlockCopy(header, 0, result, offset, header.Length);
        offset += header.Length;

        Buffer.BlockCopy(typeData, 0, result, offset, typeData.Length);
        offset += typeData.Length;

        Buffer.BlockCopy(data, 0, result, offset, data.Length);
        offset += data.Length;

        Buffer.BlockCopy(trailer, 0, result, offset, trailer.Length);

        return result;
    }

    public static byte[] WriteMap()
    {
        // %<number-of-entries>\r\n<key-1><value-1>...<key-n><value-n>
        throw new NotImplementedException("RespWriter.WriteMap is not implemented.");
    }

    public static byte[] WriteAttribute()
    {
        throw new NotImplementedException("RespWriter.WriteAttribute is not implemented.");
    }

    public static byte[] WriteSet()
    {
        // ~<number-of-elements>\r\n<element-1>...<element-n>
        throw new NotImplementedException("RespWriter.WriteSet is not implemented.");
    }

    public static byte[] WritePush()
    {
        // ><number-of-elements>\r\n<element-1>...<element-n>
        throw new NotImplementedException("RespWriter.WritePush is not implemented.");
    }

}