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

using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State.Heap;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>Manages creating heap priority queues along with their counterpart meta info.</summary>
/// <param name="registeredPQStates">The queues by name.</param>
/// <param name="priorityQueueSetFactory">Creates the queues.</param>
/// <param name="keyGroupRange">the key-group range of the elements.</param>
/// <param name="numberOfKeyGroups">the total number of key-groups of the job.</param>
[Internal]
public sealed class HeapPriorityQueuesManager(
    IDictionary<string, HeapPriorityQueueSnapshotRestoreWrapper> registeredPQStates,
    HeapPriorityQueueSetFactory priorityQueueSetFactory,
    KeyGroupRange keyGroupRange,
    int numberOfKeyGroups)
{
    /// <summary>The queues by name.</summary>
    public IDictionary<string, HeapPriorityQueueSnapshotRestoreWrapper> RegisteredPQStates =>
        registeredPQStates;

    /// <summary>Returns the queue with a name, which can also be a restored one.</summary>
    public IKeyGroupedInternalPriorityQueue<T> CreateOrUpdate<T>(
        string stateName, TypeSerializer<T> byteOrderedElementSerializer)
        where T : class, IHeapPriorityQueueElement, IPriorityComparable<T>, IKeyed
    {
        if (!registeredPQStates.TryGetValue(
            stateName, out HeapPriorityQueueSnapshotRestoreWrapper? registeredState))
        {
            var metaInfo = new RegisteredPriorityQueueStateBackendMetaInfo<T>(
                stateName, byteOrderedElementSerializer);
            return CreateInternal(metaInfo).PriorityQueue;
        }
        if (registeredState is not HeapPriorityQueueSnapshotRestoreWrapper<T> existingState
            || existingState.MetaInfo.UpdateElementSerializer(byteOrderedElementSerializer).IsIncompatible())
        {
            throw new FlinkRuntimeException(new StateMigrationException(
                "For heap backends, the new priority queue serializer must not be incompatible."));
        }
        // PORT NOTE: Java uses the given serializer, even if a reconfigured one has to replace it
        registeredPQStates[stateName] = existingState.ForUpdatedSerializer(
            existingState.MetaInfo.ElementSerializer);
        return existingState.PriorityQueue;
    }

    /// <summary>
    /// Creates a queue for restored elements.
    ///
    /// <para>PORT NOTE: calls <see cref="CreateInternal"/> by reflection, since the type of the elements is
    /// only known from the snapshot.</para>
    /// </summary>
    internal HeapPriorityQueueSnapshotRestoreWrapper Create(
        RegisteredPriorityQueueStateBackendMetaInfo metaInfo) =>
        (HeapPriorityQueueSnapshotRestoreWrapper)typeof(HeapPriorityQueuesManager)
            .GetMethod(nameof(CreateInternal), BindingFlags.Instance | BindingFlags.NonPublic)!
            .MakeGenericMethod(metaInfo.ElementType)
            .Invoke(this, BindingFlags.DoNotWrapExceptions, null, [metaInfo], null)!;

    private HeapPriorityQueueSnapshotRestoreWrapper<T> CreateInternal<T>(
        RegisteredPriorityQueueStateBackendMetaInfo<T> metaInfo)
        where T : class, IHeapPriorityQueueElement, IPriorityComparable<T>, IKeyed
    {
        var wrapper = new HeapPriorityQueueSnapshotRestoreWrapper<T>(
            priorityQueueSetFactory.Create(metaInfo.Name, metaInfo.ElementSerializer),
            metaInfo,
            keyGroupRange,
            numberOfKeyGroups);
        registeredPQStates.Add(metaInfo.Name, wrapper);
        return wrapper;
    }
}
