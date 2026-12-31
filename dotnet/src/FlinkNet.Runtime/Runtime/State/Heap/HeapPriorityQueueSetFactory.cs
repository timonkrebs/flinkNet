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

using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Runtime.State.Heap;

/// <summary>Factory for <see cref="HeapPriorityQueueSet{T}"/>.</summary>
/// <param name="keyGroupRange">the key-group range of the elements in the sets.</param>
/// <param name="totalKeyGroups">the total number of key-groups of the job.</param>
/// <param name="minimumCapacity">the minimum and initial capacity of the sets.</param>
public sealed class HeapPriorityQueueSetFactory(
    KeyGroupRange keyGroupRange, int totalKeyGroups, int minimumCapacity)
    : IPriorityQueueSetFactory
{
    /// <inheritdoc cref="IPriorityQueueSetFactory.Create"/>
    public HeapPriorityQueueSet<T> Create<T>(string stateName, TypeSerializer<T> byteOrderedElementSerializer)
        where T : class, IHeapPriorityQueueElement, IPriorityComparable<T>, IKeyed =>
        new(
            PriorityComparator.ForPriorityComparableObjects<T>(),
            minimumCapacity,
            keyGroupRange,
            totalKeyGroups);

    IKeyGroupedInternalPriorityQueue<T> IPriorityQueueSetFactory.Create<T>(
        string stateName, TypeSerializer<T> byteOrderedElementSerializer) =>
        Create(stateName, byteOrderedElementSerializer);
}
