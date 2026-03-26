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
            while (session.GetNextTransactionCommand(out PendingCommand? command))
            {
                // @TODO: should dispatch all commands then wait for them to finish
                await session.CommandExecutor.WriteCommandAsync(command);
                byte[] result = await command.Tcs.Task;
                writer.WriteBytes(result.ToArray());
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