# Redis Clone

A from-scratch reimplementation of Redis in C# — an in-memory key-value store with support for leader-follower replication. Written as part of the CodeCrafters ["Build Your Own Redis" Challenge](https://codecrafters.io/challenges/redis).

## What it does

- In-memory key-value storage with support for strings, lists, and streams
- Leader-follower replication — a primary instance propagates writes to replicas
- Understands the RESP protocol, so standard Redis clients connect without modification
- Handles concurrent clients via async I/O

## Why I built it

To understand how Redis actually works — how it handles replication, manages state across connections, and maintains performance with a single-threaded model. Building it from scratch in C# gave me a concrete understanding of event-driven architecture and distributed systems basics that reading docs alone never would.

## Getting started

```powershell
# Clone the repo
git clone https://github.com/mattleeder/codecrafters-redis-csharp
cd codecrafters-redis-csharp

# Run the server as leader (requires .NET 9+)
dotnet run --project codecrafters-redis.csproj

# Connect with the standard Redis CLI
redis-cli -p 6379
```

## Supported commands

- `PING` / `ECHO` / `TYPE`
- `GET` / `SET`
- `LPUSH` / `RPUSH` / `LRANGE` / `LLEN` / `LPOP` / `BLPOP`
- `XADD` / `XRANGE` / `XREAD`
- `INCR` / `MULTI` / `EXEC` / `DISCARD`
- `INFO`
- `REPLCONF` / `PSYNC` /  - Replication handshake
- `WAIT`

## Architecture

- **RESP parser** — a hand-rolled parser for Redis's serialisation protocol
- **DI container** - a hand-rolled DI container to handle class dependencies on program start.
- **Command dispatcher** — maps parsed commands to handler functions
- **Command executor** - single threaded command execution avoids race conditions and locks
- **Replication** — primary server propagates write commands to replica servers

## What I learned

How Redis keeps replication simple (it just replays commands), why single-threaded event loops beat thread-per-connection for I/O-bound work, and how much you can learn about a tool by trying to break it from the outside in.