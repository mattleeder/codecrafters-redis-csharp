using System.Buffers;
using System.Text;
using Microsoft.Extensions.Logging;

namespace RedisClone;

// @TODO: need to validate the responses from the primary server
static class ReplicationHandshake
{
    static async public Task PerformHandshake(
        SimpleBufferedStream bufferedStream,
        RespReader respReader, 
        RespWriter respWriter,
        ServerConfiguration serverConfiguration, 
        ILogger logger
        )
    {
        Stream underlyingStream = bufferedStream.UnderlyingStream;
        Encoding encoding = serverConfiguration.Encoding;

        logger.LogInformation("Performing replication handshake...");
        ArrayBufferWriter<byte> writer = new();

        // Send PING
        respWriter.WriteArrayHeader(1, writer);
        respWriter.WriteBulkString("PING", writer);
        await underlyingStream.WriteAsync(writer.WrittenMemory);
        
        // Expect OK
        RespValue? value = await respReader.ReadValue(bufferedStream);
        logger.LogInformation("Replication handshake: Sent PING received, '{message}'", value?.ToString());

        // Send REPLCONF listening-port
        writer.Clear();
        respWriter.WriteArrayHeader(3, writer);
        respWriter.WriteBulkString("REPLCONF", writer);
        respWriter.WriteBulkString("listening-port", writer);
        respWriter.WriteBulkString(serverConfiguration.Port.ToString(), writer);
        await underlyingStream.WriteAsync(writer.WrittenMemory);

        // Expect OK
        value = await respReader.ReadValue(bufferedStream);
        logger.LogInformation("Replication handshake: Sent REPLCONF listening-port {port}, received '{message}'", serverConfiguration.Port, value?.ToString());

        // Send REPLCONF capa psync2
        writer.Clear();
        respWriter.WriteArrayHeader(3, writer);
        respWriter.WriteBulkString("REPLCONF", writer);
        respWriter.WriteBulkString("capa", writer);
        respWriter.WriteBulkString("psync2", writer);
        await underlyingStream.WriteAsync(writer.WrittenMemory);

        // Expect OK
        value = await respReader.ReadValue(bufferedStream);
        logger.LogInformation("Replication handshake: Sent REPLCONF capa psync2, received '{message}'", value?.ToString());

        // Send PSYNC ? -1
        writer.Clear();
        respWriter.WriteArrayHeader(3, writer);
        respWriter.WriteBulkString("PSYNC", writer);
        respWriter.WriteBulkString("?", writer);
        respWriter.WriteBulkString("-1", writer);
        await underlyingStream.WriteAsync(writer.WrittenMemory);

        // Expect +FULLRESYNC <REPL_ID> 0\r\n
        value = await respReader.ReadValue(bufferedStream);
        logger.LogInformation("Replication handshake: Sent PSYNC ? -1, received '{message}'", value?.ToString());

        // Read RDB file
        // $<length_of_file>\r\n<binary_contents_of_file>
        // @TODO: only read until EOF
        ArrayBufferWriter<byte> rdbWriter = new();
        await RDBReader.ReadRDB(bufferedStream, rdbWriter);
        string rdbString = encoding.GetString(rdbWriter.WrittenSpan);

        logger.LogInformation("RDB string:\n{RDB String}", rdbString);
        logger.LogInformation("RDB Bytes:\n{RDB Bytes}", rdbWriter.WrittenSpan.ToArray());
        logger.LogInformation("Handshake complete!");
    }
}