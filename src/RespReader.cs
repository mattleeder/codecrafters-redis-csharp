using System.Numerics;
using System.Text;

namespace RedisClone;
abstract class RespValue {}

class RespSimpleString : RespValue { 
    public string Value;

    public RespSimpleString(string value) {
        this.Value = value;
    }
}
class RespSimpleError : RespValue { 
    public string Value;

    public RespSimpleError(string value) {
        this.Value = value;
    }
}
class RespInteger : RespValue { 
    public long Value;

    public RespInteger(long value)  {
        this.Value = value;
    }
}
class RespBulkString : RespValue { 
    public string Value;

    public RespBulkString(string value) {
        this.Value = value;
    }
}
class RespArray : RespValue { 
    public List<RespValue> Elements;

    public RespArray(List<RespValue> Elements) {
        this.Elements = Elements;
    }
}
class RespNull : RespValue { 
    public RespNull()
    {
        
    }
}
class RespBoolean : RespValue { 
    public bool Boolean;

    public RespBoolean(bool boolean)  {
        this.Boolean = boolean;
    }
}
class RespDouble : RespValue { 
    public double Value;

    public RespDouble(double value) {
        this.Value = value;
    }
}
class RespBigNumber : RespValue { 
    public BigInteger Value;

    public RespBigNumber(BigInteger value) {
        this.Value = value;
    }
}
class RespBulkError : RespValue { 
    public string Value;

    public RespBulkError(string value) {
        this.Value = value;
    }
}
class RespVerbatimString : RespValue { 
    public string Encoding; 
    public string Value;

    public RespVerbatimString(string encoding, string value) {
        this.Encoding = encoding;
        this.Value = value;
    }
}

class RespReaderException : Exception
{
    public RespReaderException(string message) : base(message) {}
}

class RespReader
{
    private readonly Encoding encoding;

    public RespReader(Encoding textEncoding)
    {
        this.encoding = textEncoding;
    }

    static private async Task<byte[]> ReadUntilCRLF(SimpleBufferedStream stream)
    {
        List<byte> byteList = new();
        while (true)
        {
            int currentByte = await stream.ReadByteAsync();
            if (currentByte == -1) throw new RespReaderException("Unexpected EOF.");
            if (currentByte == '\r')
            {
                int nextByte = await stream.ReadByteAsync();
                if (nextByte != '\n') throw new RespReaderException("Expected LF after CR.");
                break;
            }

            if (currentByte == '\n') throw new RespReaderException("Expected CR before LF.");

            byteList.Add((byte)currentByte);
        }

        return byteList.ToArray();
    }

    static private async Task<byte[]> ReadNBytes(SimpleBufferedStream stream, int numBytes)
    {
        byte[] buffer = new byte[numBytes];
        for (int i = 0; i < numBytes; i++)
        {
            int byteValue = await stream.ReadByteAsync();
            if (byteValue == -1)
                throw new RespReaderException("Unexpected EOF.");
            buffer[i] = (byte)byteValue;
        }
        return buffer;
    }

    private async Task<string> ReadStringUntilCRLF(SimpleBufferedStream stream)
    {
        byte[] bytes = await ReadUntilCRLF(stream);
        return encoding.GetString(bytes);
    }
    private async Task<RespSimpleString> ReadSimpleString(SimpleBufferedStream stream)
    {
        string value = await ReadStringUntilCRLF(stream);
        return new(value);
    }

    private async Task<RespSimpleError> ReadSimpleError(SimpleBufferedStream stream)
    {
        string value = await ReadStringUntilCRLF(stream);
        return new(value);
    }

    private async Task<RespInteger> ReadInteger(SimpleBufferedStream stream)
    {
        string numAsString = await ReadStringUntilCRLF(stream);
        if (!long.TryParse(numAsString, out var value)) throw new RespReaderException($"Invalid integer: {numAsString}");
        return new(value);
    }

    private async Task<RespBulkString> ReadBulkString(SimpleBufferedStream stream)
    {
        // @TODO: should consider string builder and reading max of X bytes
        RespInteger length = await ReadInteger(stream);
        byte[] buffer = await ReadNBytes(stream, (int)length.Value);
        await ReadStringUntilCRLF(stream); // Consume \r\n
        string value = encoding.GetString(buffer);
        return new(value);
    }

    private async Task<RespArray> ReadArray(SimpleBufferedStream stream)
    {
        List<RespValue> value = new();
        RespInteger numElements = await ReadInteger(stream);
        for (int i = 0; i < numElements.Value; i++)
        {
            RespValue respValue = await ReadValue(stream) ?? throw new RespReaderException("Unexpected EOF.");
            value.Add(respValue);
        }

        return new(value);
    }

    private async Task<RespNull> ReadNull(SimpleBufferedStream stream)
    {
        // _\r\n
        byte[] buffer = await ReadNBytes(stream, 3);
        if (buffer[1] != '\r' || buffer[2] != '\n') throw new RespReaderException("Null should only contain _\\r\\n.");
        return new();
    }

    private async Task<RespBoolean> ReadBoolean(SimpleBufferedStream stream)
    {
        string booleanString = await ReadStringUntilCRLF(stream);
        bool value;
        if (booleanString == "t") value = true;
        else if (booleanString == "f") value = false;
        else throw new RespReaderException($"Invalid boolean: {booleanString}");
        return new(value);
    }


    public async Task<RespValue?> ReadValue(SimpleBufferedStream stream)
    {
        int prefixInt = await stream.ReadByteAsync();
        char prefix = (char)prefixInt;

        // End of stream
        if (prefixInt == -1)
        {
            return null;
        }
        
        Console.WriteLine($"prefix: {prefixInt}('{prefix}')");

        return prefix switch
        {
            '+' => await ReadSimpleString(stream),
            '-' => await ReadSimpleError(stream),
            ':' => await ReadInteger(stream),
            '$' => await ReadBulkString(stream),
            '*' => await ReadArray(stream),
            '_' => await ReadNull(stream),
            '#' => await ReadBoolean(stream),
            // ',' => ReadDouble(stream),
            // '(' => ReadBigNumber(stream),
            // '!' => ReadBulkError(stream),
            // '=' => ReadVerbatimString(stream),
            // '%' => ReadMap(stream),
            // '|' => ReadAttribute(stream),
            // '~' => ReadSet(stream),
            // '>' => ReadPush(stream),
            _ => throw new RespReaderException($"Unexpected prefixInt: {prefixInt}")
        };
    }
}