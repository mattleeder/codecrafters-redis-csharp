namespace RedisClone;

record CommandFlag (string Name, int ArgCount);

class FlagParserException : Exception
{
    public FlagParserException(string message) : base(message) { }
}

class FlagParser
{
    private readonly Dictionary<string, string[]> parsedFlags = new(StringComparer.OrdinalIgnoreCase);

    public FlagParser(string[] args, CommandFlag[] validFlags)
    {
        using IEnumerator<string>? argsEnumerator = ((IEnumerable<string>)args).GetEnumerator();
        while (argsEnumerator.MoveNext())
        {
            string arg = argsEnumerator.Current.ToUpperInvariant();

            CommandFlag? flag = validFlags.FirstOrDefault(f => f.Name.Equals(arg, StringComparison.InvariantCultureIgnoreCase));
            if (flag != null)
            {
                string[] values = Array.Empty<string>();
                if (flag.ArgCount > 0)
                {
                    values = new string[flag.ArgCount];
                    for (int i = 0; i < flag.ArgCount; i++)
                    {
                        if (!argsEnumerator.MoveNext())
                            throw new CommandParserException($"{flag.Name} requires {flag.ArgCount} argument(s).");
                        values[i] = argsEnumerator.Current;
                    }
                }

                parsedFlags[flag.Name] = values;
            }
            else
            {
                throw new FlagParserException("Unknown flag");
            }
        }
    }

    public bool HasFlag(string name) => parsedFlags.ContainsKey(name);

    public string[] GetFlagValues(string name) => parsedFlags.TryGetValue(name, out string[]? vals) ? vals : Array.Empty<string>();
}