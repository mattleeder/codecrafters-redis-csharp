using System.Net;
using System.Text;

namespace RedisClone;

public class ServerConfiguration
{
    public int Port { get; set; } = CompileTimeConfiguration.Port;
    public ServerRole Role { get; set; } = ServerRole.Primary;
    public IPEndPoint? PrimaryEndPoint { get; set; }
    public string? ReplicationId { get; set; } = GenerateRandomString(40);
    public long ReplicationOffset { get; set; } = 0;
    public Encoding Encoding { get; } = Encoding.UTF8;
    public string RoleString => Role switch
    {
        ServerRole.Primary => "master", // codecrafters expects master/slave @TODO: change when possible
        ServerRole.Replica => "slave",
        _ => throw new ArgumentOutOfRangeException(nameof(Role), Role, null)
    };

    private static string GenerateRandomString(int length)
    {
        const string chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
        Random random = Random.Shared;
        char[] result = new char[length];

        for (int i = 0; i < length; i++)
        {
            result[i] = chars[random.Next(chars.Length)];
        }

        return new string(result);
    }
}