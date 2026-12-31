/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

namespace FlinkNet.Runtime.State.Heap;

/// <summary>
/// A heap-based priority queue with set semantics, based on <see cref="HeapPriorityQueue{T}"/>. The heap is
/// supported by hash set for fast contains (de-duplication) and deletes. Object identification happens based
/// on <see cref="object.Equals(object)"/>.
///
/// <para>Possible future improvements:</para>
///
/// <list type="bullet">
/// <item><description>We could also implement shrinking for the heap and the deduplication
/// set.</description></item>
/// </list>
/// </summary>
/// <typeparam name="T">type of the contained elements.</typeparam>
public class HeapPriorityQueueSet<T> : HeapPriorityQueue<T>, IKeyGroupedInternalPriorityQueue<T>
    where T : class, IHeapPriorityQueueElement, IKeyed
{
    /// <summary>This array contains one hash set per key-group. The sets are used for fast de-duplication and
    /// deletes of elements.</summary>
    private readonly HashSet<T>[] _deduplicationSetsByKeyGroup;

    /// <summary>The key-group range of elements that are managed by this queue.</summary>
    private readonly KeyGroupRange _keyGroupRange;

    /// <summary>The total number of key-groups of the job.</summary>
    private readonly int _totalNumberOfKeyGroups;

    /// <summary>Creates an empty <see cref="HeapPriorityQueueSet{T}"/> with the requested initial
    /// capacity.</summary>
    /// <param name="elementPriorityComparator">comparator for the priority of contained elements.</param>
    /// <param name="minimumCapacity">the minimum and initial capacity of this priority queue.</param>
    /// <param name="keyGroupRange">the key-group range of the elements in this set.</param>
    /// <param name="totalNumberOfKeyGroups">the total number of key-groups of the job.</param>
    public HeapPriorityQueueSet(
        IPriorityComparator<T> elementPriorityComparator,
        int minimumCapacity,
        KeyGroupRange keyGroupRange,
        int totalNumberOfKeyGroups)
        : base(elementPriorityComparator, minimumCapacity)
    {
        _totalNumberOfKeyGroups = totalNumberOfKeyGroups;
        _keyGroupRange = keyGroupRange;

        int keyGroupsInLocalRange = keyGroupRange.NumberOfKeyGroups;
        int deduplicationSetSize = 1 + (minimumCapacity / keyGroupsInLocalRange);
        _deduplicationSetsByKeyGroup = new HashSet<T>[keyGroupsInLocalRange];
        for (int i = 0; i < keyGroupsInLocalRange; ++i)
        {
            _deduplicationSetsByKeyGroup[i] = new HashSet<T>(deduplicationSetSize);
        }
    }

    /// <inheritdoc/>
    public override T? Poll()
    {
        T? toRemove = base.Poll();
        if (toRemove is not null)
        {
            GetDedupSetForElement(toRemove).Remove(toRemove);
        }
        return toRemove;
    }

    /// <summary>Adds the element to the queue. In contrast to the superclass and to maintain set semantics,
    /// this happens only if no such element is already contained (determined by
    /// <see cref="object.Equals(object)"/>).</summary>
    /// <returns>true if the operation changed the head element or if is it unclear if the head element
    /// changed. Only returns false iff the head element was not changed by this operation.</returns>
    public override bool Add(T toAdd) => GetDedupSetForElement(toAdd).Add(toAdd) && base.Add(toAdd);

    /// <summary>In contrast to the superclass and to maintain set semantics, removal here is based on
    /// comparing the given element via <see cref="object.Equals(object)"/>.</summary>
    /// <returns>true if the operation changed the head element or if is it unclear if the head element
    /// changed. Only returns false iff the head element was not changed by this operation.</returns>
    public override bool Remove(T toRemove)
    {
        HashSet<T> dedupSet = GetDedupSetForElement(toRemove);
        if (!dedupSet.TryGetValue(toRemove, out T? storedElement))
        {
            return false;
        }
        dedupSet.Remove(storedElement);
        return base.Remove(storedElement);
    }

    /// <inheritdoc/>
    public override void Clear()
    {
        base.Clear();
        foreach (HashSet<T> elementHashSet in _deduplicationSetsByKeyGroup)
        {
            elementHashSet.Clear();
        }
    }

    /// <inheritdoc/>
    public IReadOnlyCollection<T> GetSubsetForKeyGroup(int keyGroupId) => GetDedupSetForKeyGroup(keyGroupId);

    private HashSet<T> GetDedupSetForKeyGroup(int keyGroupId) =>
        _keyGroupRange.Contains(keyGroupId)
            ? _deduplicationSetsByKeyGroup[keyGroupId - _keyGroupRange.StartKeyGroup]
            : throw new ArgumentException($"{_keyGroupRange} does not contain key group {keyGroupId}");

    private HashSet<T> GetDedupSetForElement(T element) =>
        GetDedupSetForKeyGroup(
            KeyGroupRangeAssignment.ComputeKeyGroupForKeyHash(element.KeyHashCode, _totalNumberOfKeyGroups));
}
