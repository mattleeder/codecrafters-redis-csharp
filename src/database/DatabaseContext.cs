using System.Text;

namespace RedisClone;

class DatabaseContext
{
    public RedisDatabase Database { get; }
    public Encoding Encoding { get; }

    public DatabaseContext(RedisDatabase database, Encoding encoding)
    {
        Database = database;
        Encoding = encoding;
    }
}