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
using FlinkNet.Runtime.State.Heap;

namespace FlinkNet.Runtime.State;

/// <summary>Factory for <see cref="IKeyGroupedInternalPriorityQueue{T}"/> instances.</summary>
public interface IPriorityQueueSetFactory
{
    /// <summary>Creates a <see cref="IKeyGroupedInternalPriorityQueue{T}"/>.</summary>
    /// <param name="stateName">unique name for associated with this queue.</param>
    /// <param name="byteOrderedElementSerializer">a serializer that with a format that is lexicographically
    /// ordered in alignment with the priority of the elements.</param>
    /// <typeparam name="T">type of the stored elements.</typeparam>
    /// <returns>the queue with the specified unique name.</returns>
    IKeyGroupedInternalPriorityQueue<T> Create<T>(
        string stateName, TypeSerializer<T> byteOrderedElementSerializer)
        where T : class, IHeapPriorityQueueElement, IPriorityComparable<T>, IKeyed;
}
