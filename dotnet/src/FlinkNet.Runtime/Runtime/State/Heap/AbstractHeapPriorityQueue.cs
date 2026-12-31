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

using System.Collections;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Abstract base class for heap (object array) based implementations of priority queues, with
/// support for fast deletes via <see cref="IHeapPriorityQueueElement"/>.</summary>
/// <typeparam name="T">type of the elements contained in the priority queue.</typeparam>
public abstract class AbstractHeapPriorityQueue<T> : IInternalPriorityQueue<T>
    where T : class, IHeapPriorityQueueElement
{
    /// <summary>The array that represents the heap-organized priority queue.</summary>
    private protected T?[] _queue;

    /// <summary>The current size of the priority queue.</summary>
    private protected int _size;

    protected AbstractHeapPriorityQueue(int minimumCapacity) =>
        _queue = new T?[HeadElementIndex + minimumCapacity];

    /// <inheritdoc/>
    public virtual T? Poll() => _size > 0 ? RemoveInternal(HeadElementIndex) : null;

    /// <inheritdoc/>
    public T? Peek() =>
        // References to removed elements are expected to become set to null.
        _queue[HeadElementIndex];

    /// <inheritdoc/>
    public virtual bool Add(T toAdd)
    {
        AddInternal(toAdd);
        return toAdd.InternalIndex == HeadElementIndex;
    }

    /// <inheritdoc/>
    public virtual bool Remove(T toRemove)
    {
        int elementIndex = toRemove.InternalIndex;
        RemoveInternal(elementIndex);
        return elementIndex == HeadElementIndex;
    }

    /// <inheritdoc/>
    public bool IsEmpty => _size == 0;

    /// <inheritdoc/>
    public int Count => _size;

    /// <inheritdoc/>
    public void AddAll(IReadOnlyCollection<T>? toAdd)
    {
        if (toAdd is null)
        {
            return;
        }

        ResizeForBulkLoad(toAdd.Count);
        foreach (T element in toAdd)
        {
            Add(element);
        }
    }

    /// <summary>Returns the elements in the order of the array.</summary>
    public T[] ToArray()
    {
        var elements = new T[_size];
        Array.Copy(_queue, HeadElementIndex, elements, 0, _size);
        return elements;
    }

    /// <summary>Returns an enumerator over the elements in this queue. The enumerator does not return the
    /// elements in any particular order.</summary>
    public IEnumerator<T> GetEnumerator()
    {
        int endIdx = HeadElementIndex + _size;
        for (int runningIdx = HeadElementIndex; runningIdx < endIdx; runningIdx++)
        {
            yield return _queue[runningIdx]!;
        }
    }

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <summary>Clears the queue.</summary>
    public virtual void Clear()
    {
        Array.Clear(_queue, HeadElementIndex, _size);
        _size = 0;
    }

    private protected void ResizeForBulkLoad(int totalSize)
    {
        if (totalSize > _queue.Length)
        {
            ResizeQueueArray(totalSize + (long)(totalSize >>> 3), totalSize);
        }
    }

    private protected void ResizeQueueArray(long desiredSize, long minRequiredSize)
    {
        if (minRequiredSize > Array.MaxLength)
        {
            throw new InsufficientMemoryException(
                $"Required minimum heap size {minRequiredSize} exceeds maximum size of {Array.MaxLength}.");
        }
        Array.Resize(ref _queue, (int)Math.Min(desiredSize, Array.MaxLength));
    }

    private protected void MoveElementToIdx(T element, int idx)
    {
        _queue[idx] = element;
        element.InternalIndex = idx;
    }

    /// <summary>Implements how to remove the element at the given index from the queue.</summary>
    /// <param name="elementIndex">the index to remove.</param>
    /// <returns>the removed element.</returns>
    protected abstract T RemoveInternal(int elementIndex);

    /// <summary>Implements how to add an element to the queue.</summary>
    /// <param name="toAdd">the element to add.</param>
    protected abstract void AddInternal(T toAdd);

    /// <summary>The start index of the queue elements in the array.</summary>
    protected abstract int HeadElementIndex { get; }
}
