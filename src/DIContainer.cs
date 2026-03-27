using System.Collections.Concurrent;

namespace RedisClone;

class DIContainerBuilderException : Exception
{
    public DIContainerBuilderException(string message) : base(message) { }
}

// Written own class for learning instead of using microsoft inbuilt
class DIContainerBuilder
{
    private Func<DIContainer, Task>? run;
    // DIContainerBuilder is not thread safe but should not need to be
    // if we need thread safety, swap these for ConcurrentDictionary
    private readonly Dictionary<Type, Lazy<object>> services;
    private readonly Dictionary<Type, Func<DIContainer, object>> factories;
    public DIContainerBuilder(
        Dictionary<Type, Func<DIContainer, object>> factories,
        Dictionary<Type, Lazy<object>> services
        )
    {
        this.run = null;
        this.factories = new(factories);
        this.services = new(services);
    }

    public void AddFactory<T>(Func<DIContainer, T> factory) where T : notnull
    {
        Type type = typeof(T);
        if (!factories.TryAdd(type, diContainer => factory(diContainer)))
        {
            throw new DIContainerBuilderException($"Factory of type '{type}' is already registered");
        }
    }

    public void AddService<T>(T service) where T : notnull
    {
        Type type = typeof(T);
        if (!services.TryAdd(type, new Lazy<object>(service)))
        {
            throw new DIContainerBuilderException($"Service of type '{type}' is already registered");
        }
    }

    public void SetRun(Func<DIContainer, Task> run)
    {
        this.run = run;
    }

    public DIContainer Build()
    {
        if (run == null)
        {
            throw new DIContainerBuilderException("'Action? run' must not be null");
        }

        return new DIContainer(
            run,
            new ConcurrentDictionary<Type, Lazy<object>>(services), 
            new ConcurrentDictionary<Type, Func<DIContainer, object>>(factories));
    }

}

class DIContainerException : Exception
{
    public DIContainerException(string message) : base(message) { }
}
class DIContainer
{
    private readonly Func<DIContainer, Task> run;
    private readonly ConcurrentDictionary<Type, Lazy<object>> services;
    private readonly ConcurrentDictionary<Type, Func<DIContainer, object>> factories;
    private readonly ThreadLocal<HashSet<Type>> resolving = new(() => new());

    public DIContainer(
        Func<DIContainer, Task> run,
        ConcurrentDictionary<Type, Lazy<object>> services, 
        ConcurrentDictionary<Type, Func<DIContainer, object>> factories)
    {
        this.run = run;
        this.services = services;
        this.factories = factories;
    }

    public T GetService<T>() where T : notnull
    {
        Type type = typeof(T);

        // Resolving is used to avoid circular dependencies
        // It works by adding any type currently being resolved to a thread local hash set
        // If the type is already in the hash set it means it was already being resolved
        // And we have entered into an infinite loop

        if (!resolving.Value!.Add(type))
        {
            throw new DIContainerException($"Circular dependency detected for type '{type}'");
        }

        try
        {
            // Two threads can call this at the same time only one instance will get stored and
            // they will both use the stored instance and the other will be silently dropped
            // but the factory will still end up running twice which is wasted work
            // To minimise the wasted work we use Lazy<object> as it is cheaper

            Lazy<object> service = services.GetOrAdd(type, _ => new Lazy<object>(() =>
            {
                // Try to build
                if (!factories.TryGetValue(type, out Func<DIContainer, object>? factory))
                {
                    throw new DIContainerException($"Service of type '{type}' does not exist and there is no factory for it");
                }

                object instance = factory(this) ?? throw new DIContainerException($"Factory for '{type}' returned null");
                
                // @TODO: Is this check neccessary?
                if (instance is not T)
                {
                    throw new DIContainerException($"Factory produced service of type '{instance.GetType()}' but expected type '{type}'");
                }

                return instance;
            }));
            return (T)service.Value;
        }
        finally
        {
            resolving.Value.Remove(type);
        }
    }

    public async Task Run()
    {
        await run(this);
    }
}