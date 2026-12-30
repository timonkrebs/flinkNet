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

using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.Util.Event;

namespace FlinkNet.Runtime.Io.Network;

/// <summary>The task event publisher is used for publishing the event to the registered
/// <see cref="IEventListener{T}"/> instances.</summary>
public interface ITaskEventPublisher
{
    /// <summary>Publishes the event to the registered <see cref="IEventListener{T}"/> instances.</summary>
    /// <param name="partitionId">the partition ID to get registered handlers</param>
    /// <param name="event">the task event to be published to the handlers</param>
    /// <returns>whether the event was published to a registered event handler or not</returns>
    bool Publish(ResultPartitionID partitionId, TaskEvent @event);
}
