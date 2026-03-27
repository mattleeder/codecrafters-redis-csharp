namespace RedisClone;

class MultiCommand : ISessionCommand
{
    public ValueTask ExecuteOnSession(SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        if (!session.StartTransaction())
        {
            writer.WriteSimpleError("ERR MULTI calls cannot be nested");
            return new();
        }

        writer.WriteSimpleString("OK");
        return new();
    }
}

class ExecCommand : ISessionCommand
{
    public async ValueTask ExecuteOnSession(SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        if (!session.IsTransactionActive)
        {
            writer.WriteSimpleError("ERR EXEC without MULTI");
            return;
        }

        try
        {
            writer.WriteArrayHeader(session.TransactionQueueCount);

            // Collect commands and dispatch all upfront
            List<PendingCommand> commands = new(session.TransactionQueueCount);
            while (session.GetNextTransactionCommand(out PendingCommand? command))
            {
                await session.CommandExecutor.WriteCommandAsync(command);
                commands.Add(command);
            }

            // Await all results
            // Could also loop and await each command individually
            byte[][] results = await Task.WhenAll(commands.Select(c => c.Tcs.Task));
            foreach (byte[] result in results)
            {
                writer.WriteBytes(result);
            }
        }
        finally
        {
            session.EndTransaction();
        }
        return;
    }
}

class DiscardCommand : ISessionCommand
{
    public ValueTask ExecuteOnSession(SessionContext session)
    {
        ResponseWriter writer = session.ResponseWriter;
        if (!session.EndTransaction())
        {
            writer.WriteSimpleError("ERR DISCARD without MULTI");
            return new();
        }

        session.ClearTransactionQueue();
        writer.WriteSimpleString("OK");
        return new();
    }
}