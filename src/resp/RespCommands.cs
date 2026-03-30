namespace RedisClone;

static class RespCommands {
    public static readonly RespValue ReplconfGetAck = new RespArray(
        new List<RespValue>() {
            new RespBulkString("REPLCONF"),
            new RespBulkString("GETACK"),
            new RespBulkString("*")
    });
}