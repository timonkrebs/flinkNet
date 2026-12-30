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

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// A deque-like data structure that supports prioritization of elements, such they will be polled before any
/// non-priority elements.
/// </summary>
/// <typeparam name="T">the element type.</typeparam>
public sealed class PrioritizedDeque<T> : IReadOnlyCollection<T>
    where T : class
{
    private readonly LinkedList<T> _deque = new();

    private LinkedListNode<T>? _lastPriorityElement;

    /// <summary>Returns the current number of priority elements ([0; <see cref="Count"/>]).</summary>
    public int NumPriorityElements { get; private set; }

    /// <summary>Returns the number of priority and non-priority elements.</summary>
    public int Count => _deque.Count;

    /// <summary>Returns true if there are no elements.</summary>
    public bool IsEmpty => _deque.Count == 0;

    /// <summary>Adds a priority element to this deque, such that it will be polled after all existing
    /// priority elements but before any non-priority element.</summary>
    /// <param name="element">the element to add</param>
    public void AddPriorityElement(T element)
    {
        _lastPriorityElement = _lastPriorityElement is null
            ? _deque.AddFirst(element)
            : _deque.AddAfter(_lastPriorityElement, element);
        NumPriorityElements++;
    }

    /// <summary>Adds a non-priority element to this deque, which will be polled last.</summary>
    /// <param name="element">the element to add</param>
    public void Add(T element) => _deque.AddLast(element);

    /// <summary>Convenience method for adding an element with optional priority and prior removal.</summary>
    /// <param name="element">the element to add</param>
    /// <param name="priority">flag indicating if it's a priority or non-priority element</param>
    /// <param name="prioritize">flag that hints that the element is already in this deque, potentially as
    /// non-priority element.</param>
    public void Add(T element, bool priority, bool prioritize)
    {
        if (!priority)
        {
            Add(element);
        }
        else if (prioritize)
        {
            Prioritize(element);
        }
        else
        {
            AddPriorityElement(element);
        }
    }

    /// <summary>Prioritizes an already existing element. Note that this method assumes identity.</summary>
    /// <param name="element">the element to prioritize.</param>
    public void Prioritize(T element)
    {
        // Already prioritized? Then, do not reorder elements.
        if (ContainsPriorityElement(element))
        {
            return;
        }

        LinkedListNode<T>? node =
            _lastPriorityElement is null ? _deque.First : _lastPriorityElement.Next;
        while (node is not null && !ReferenceEquals(node.Value, element))
        {
            node = node.Next;
        }

        // Remove the given element.
        if (node is not null)
        {
            _deque.Remove(node);
        }

        AddPriorityElement(element);
    }

    /// <summary>Find first element matching the predicate, remove it from the
    /// <see cref="PrioritizedDeque{T}"/> and return it.</summary>
    /// <returns>removed element</returns>
    /// <exception cref="InvalidOperationException">if there is no such element</exception>
    public T GetAndRemove(Predicate<T> preCondition)
    {
        int index = 0;
        for (LinkedListNode<T>? node = _deque.First; node is not null; node = node.Next, index++)
        {
            if (preCondition(node.Value))
            {
                Remove(node, index < NumPriorityElements);
                return node.Value;
            }
        }

        throw new InvalidOperationException("The deque has no such element.");
    }

    /// <summary>Polls the first priority element or non-priority element if the former does not
    /// exist.</summary>
    /// <returns>the first element or null.</returns>
    public T? Poll()
    {
        LinkedListNode<T>? first = _deque.First;
        if (first is null)
        {
            return null;
        }

        Remove(first, NumPriorityElements > 0);
        return first.Value;
    }

    /// <summary>Returns the first priority element or non-priority element if the former does not
    /// exist.</summary>
    /// <returns>the first element or null.</returns>
    public T? Peek() => _deque.First?.Value;

    /// <summary>Returns the last non-priority element or priority element if the former does not
    /// exist.</summary>
    /// <returns>the last element or null.</returns>
    public T? PeekLast() => _deque.Last?.Value;

    /// <summary>Returns whether the given element is a known priority element. Test is performed by
    /// identity.</summary>
    public bool ContainsPriorityElement(T element) => Contains(element, NumPriorityElements);

    /// <summary>Returns whether the given element is contained in this list. Test is performed by
    /// identity.</summary>
    public bool Contains(T element) => Contains(element, Count);

    private bool Contains(T element, int numElements)
    {
        LinkedListNode<T>? node = _deque.First;
        for (int i = 0; i < numElements; i++)
        {
            if (ReferenceEquals(node!.Value, element))
            {
                return true;
            }
            node = node.Next;
        }
        return false;
    }

    /// <summary>Removes all priority and non-priority elements.</summary>
    public void Clear()
    {
        _deque.Clear();
        _lastPriorityElement = null;
        NumPriorityElements = 0;
    }

    public IEnumerator<T> GetEnumerator() => _deque.GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    public override string ToString() => $"[{string.Join(", ", _deque)}]";

    private void Remove(LinkedListNode<T> node, bool isPriorityElement)
    {
        if (isPriorityElement)
        {
            NumPriorityElements--;
            if (node == _lastPriorityElement)
            {
                _lastPriorityElement = node.Previous;
            }
        }
        _deque.Remove(node);
    }
}
