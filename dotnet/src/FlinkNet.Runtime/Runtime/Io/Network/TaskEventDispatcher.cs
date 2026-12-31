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

using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Io.Network.Partition.Consumer;
using FlinkNet.Runtime.Util.Event;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network;

/// <summary>
/// The task event dispatcher dispatches events flowing backwards from a consuming task to the task producing
/// the consumed result.
///
/// <para>Backwards events only work for tasks, which produce pipelined results, where both the producing and
/// consuming task are running at the same time.</para>
/// </summary>
public class TaskEventDispatcher : ITaskEventPublisher
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(TaskEventDispatcher));

    private readonly Dictionary<ResultPartitionID, TaskEventHandler> _registeredHandlers = [];

    /// <summary>Registers the given partition for incoming task events allowing calls to
    /// <see cref="SubscribeToEvent"/>.</summary>
    /// <param name="partitionId">the partition ID</param>
    public void RegisterPartition(ResultPartitionID partitionId)
    {
        ArgumentNullException.ThrowIfNull(partitionId);

        using (Synchronized.On(_registeredHandlers))
        {
            Log.LogDebug("registering {PartitionId}", partitionId);

            // PORT NOTE: Java replaces the registered handler, and its listeners, before it throws the
            // exception.
            if (!_registeredHandlers.TryAdd(partitionId, new TaskEventHandler()))
            {
                throw new InvalidOperationException(
                    $"Partition {partitionId} already registered at task event dispatcher.");
            }
        }
    }

    /// <summary>Removes the given partition from listening to incoming task events, thus forbidding calls to
    /// <see cref="SubscribeToEvent"/>.</summary>
    /// <param name="partitionId">the partition ID</param>
    public void UnregisterPartition(ResultPartitionID partitionId)
    {
        ArgumentNullException.ThrowIfNull(partitionId);

        using (Synchronized.On(_registeredHandlers))
        {
            Log.LogDebug("unregistering {PartitionId}", partitionId);

            // NOTE: tolerate un-registration of non-registered task (unregister is always called
            //       in the cleanup phase of a task even if it never came to the registration)
            _registeredHandlers.Remove(partitionId);
        }
    }

    /// <summary>Subscribes a listener to this dispatcher for events on a partition.</summary>
    /// <param name="partitionId">ID of the partition to subscribe for (must be registered via
    /// <see cref="RegisterPartition"/> first!)</param>
    /// <param name="eventListener">the event listener to subscribe</param>
    /// <param name="eventType">event type to subscribe to</param>
    public void SubscribeToEvent(
        ResultPartitionID partitionId, IEventListener<TaskEvent> eventListener, Type eventType)
    {
        ArgumentNullException.ThrowIfNull(partitionId);
        ArgumentNullException.ThrowIfNull(eventListener);
        ArgumentNullException.ThrowIfNull(eventType);

        TaskEventHandler taskEventHandler = GetHandler(partitionId)
            ?? throw new InvalidOperationException(
                $"Partition {partitionId} not registered at task event dispatcher.");
        taskEventHandler.Subscribe(eventListener, eventType);
    }

    /// <summary>
    /// Publishes the event to the registered <see cref="IEventListener{T}"/> instances.
    ///
    /// <para>This method is called directly from a <see cref="LocalInputChannel"/>.</para>
    /// </summary>
    /// <returns>whether the event was published to a registered event handler (initiated via
    /// <see cref="RegisterPartition"/>) or not</returns>
    public bool Publish(ResultPartitionID partitionId, TaskEvent @event)
    {
        ArgumentNullException.ThrowIfNull(partitionId);
        ArgumentNullException.ThrowIfNull(@event);

        if (GetHandler(partitionId) is not { } taskEventHandler)
        {
            return false;
        }

        taskEventHandler.Publish(@event);
        return true;
    }

    /// <summary>Removes all registered event handlers.</summary>
    public void ClearAll()
    {
        using (Synchronized.On(_registeredHandlers))
        {
            _registeredHandlers.Clear();
        }
    }

    private TaskEventHandler? GetHandler(ResultPartitionID partitionId)
    {
        using (Synchronized.On(_registeredHandlers))
        {
            return _registeredHandlers.GetValueOrDefault(partitionId);
        }
    }
}
