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

using System.Diagnostics.CodeAnalysis;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>A basic queue with duplicated elements ignored during <see cref="Add"/>.</summary>
public class DeduplicatedQueue<T>
    where T : notnull
{
    /// <summary>The major component to store elements.</summary>
    private readonly LinkedList<T> _queue = new();

    /// <summary>Saves the same elements as the queue, but helps to deduplicate elements at constant time
    /// complexity.</summary>
    private readonly Dictionary<T, LinkedListNode<T>> _nodes = [];

    public bool IsEmpty => _nodes.Count == 0;

    public IEnumerable<T> Values => _queue;

    /// <returns>true if this queue did not already contain the specified element</returns>
    public bool Add(T element)
    {
        if (_nodes.ContainsKey(element))
        {
            return false;
        }

        _nodes.Add(element, _queue.AddLast(element));
        return true;
    }

    public bool TryPeek([MaybeNullWhen(false)] out T element)
    {
        element = _queue.First is null ? default : _queue.First.Value;
        return _queue.First is not null;
    }

    public bool TryPoll([MaybeNullWhen(false)] out T element) => TryPeek(out element) && Remove(element);

    public bool Remove(T element)
    {
        if (!_nodes.Remove(element, out LinkedListNode<T>? node))
        {
            return false;
        }

        _queue.Remove(node);
        return true;
    }
}
