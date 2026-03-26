using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;

namespace RedisClone;

class ByExpiryTime : IComparer<BlockedClient>
{
    public int Compare(BlockedClient? x, BlockedClient? y)
    {
        if(ReferenceEquals(x, y))
        {
            return 0;
        }

        if (x == null)
        {
            return -1;
        }

        if (y == null)
        {
            return 1;
        }

        // Sorted set does not allow duplicates, if the expiry
        // times are equal it will think the values are equal
        // so if cmp == 0 we must tie-break
        int cmp = x.ExpiryTimeUtc.CompareTo(y.ExpiryTimeUtc);
        if (cmp != 0)
        {
            return cmp;
        }

        // We cant just return 1 as the Compare function must be asymmetric
        // Compare(x, y) == -Compare(y, x)
        // Instead each BlockedClient is given a unique, sequential id on creation
        return x.Id.CompareTo(y.Id);
    }
}

class DualQueue<T> where T : notnull
{
    // Queue that records insertion order as well as sort order
    // by a specified comparer
    private readonly SortedSet<T> sortedSet;
    private readonly LinkedList<T> linkedList;
    // Dictionary used to look up nodes for removal via expiry methods
    private readonly Dictionary<T, LinkedListNode<T>> nodeMap;

    public DualQueue(IComparer<T> comparer)
    {
        sortedSet = new(comparer);
        linkedList = new();
        nodeMap = new();
    }

    public void Add(T element)
    {
        // sortedSet.Add(element) will return false if comparer returns 0
        // only true if ReferenceEquals(x, y)
        // if uncaught linkedList and sortedSet would deviate
        bool added = sortedSet.Add(element);
        Debug.Assert(added, "Element already exists in DualQueue");
        nodeMap[element] = linkedList.AddLast(element);
    }


    public void Remove(T element)
    {
        sortedSet.Remove(element);
        linkedList.Remove(element);
        nodeMap.Remove(element);
    }

    public bool TryPeekNextByInsertion([NotNullWhen(true)] out T? element)
    {
        var firstNode = linkedList.First;
        if (firstNode == null || firstNode.Value == null)
        {
            element = default;
            return false;
        }

        element = firstNode.Value;
        return true;
    }

    public bool TryPopNextByInsertion([NotNullWhen(true)] out T? element)
    {
        if (!TryPeekNextByInsertion(out element))
        {
            return false;
        }

        linkedList.RemoveFirst();
        sortedSet.Remove(element);
        nodeMap.Remove(element);
        return true;
    }

    public bool TryPeekNextByExpiry([NotNullWhen(true)] out T? element)
    {
        element = sortedSet.Min;
        if (element == null)
        {
            element = default;
            return false;
        }
        return true;
    }

    public bool TryPopNextByExpiry([NotNullWhen(true)] out T? element)
    {
        if (!TryPeekNextByExpiry(out element))
        {
            return false;
        }

        if (nodeMap.TryGetValue(element, out LinkedListNode<T>? node))
        {
            sortedSet.Remove(element);
            linkedList.Remove(node);
            nodeMap.Remove(element);
        }
        return true;
    }
}