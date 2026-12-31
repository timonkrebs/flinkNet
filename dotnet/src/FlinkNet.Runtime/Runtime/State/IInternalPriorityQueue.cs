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

using FlinkNet.Annotations;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Interface for collection that gives in order access to elements w.r.t their priority. It can be enumerated
/// without a guaranteed order, and the enumerator must be disposed after usage.
/// </summary>
/// <typeparam name="T">type of elements in the ordered set.</typeparam>
[Internal]
public interface IInternalPriorityQueue<T> : IEnumerable<T>
    where T : class
{
    /// <summary>
    /// Retrieves and removes the first element (w.r.t. the order) of this set, or returns null if this set is
    /// empty.
    ///
    /// <para>NOTE: Correct key (i.e. the key of the polled element) must be set on the key context before
    /// calling this method.</para>
    /// </summary>
    /// <returns>the first element of this ordered set, or null if this set is empty.</returns>
    T? Poll();

    /// <summary>Retrieves, but does not remove, the element (w.r.t. order) of this set, or returns null if
    /// this set is empty.</summary>
    /// <returns>the first element (w.r.t. order) of this ordered set, or null if this set is empty.</returns>
    T? Peek();

    /// <summary>Adds the given element to the set, if it is not already contained.</summary>
    /// <param name="toAdd">the element to add to the set.</param>
    /// <returns>true if the operation changed the head element or if it is unclear if the head element
    /// changed. Only returns false if the head element was not changed by this operation.</returns>
    bool Add(T toAdd);

    /// <summary>
    /// Removes the given element from the set, if is contained in the set.
    ///
    /// <para>NOTE: Correct key (i.e. the key of the polled element) must be set on the key context before
    /// calling this method.</para>
    /// </summary>
    /// <param name="toRemove">the element to remove.</param>
    /// <returns>true if the operation changed the head element or if it is unclear if the head element
    /// changed. Only returns false if the head element was not changed by this operation.</returns>
    bool Remove(T toRemove);

    /// <summary>Whether the set contains no elements.</summary>
    bool IsEmpty => Count == 0;

    /// <summary>The number of elements in this set.</summary>
    int Count { get; }

    /// <summary>Adds all the given elements to the set.</summary>
    void AddAll(IReadOnlyCollection<T>? toAdd);
}
