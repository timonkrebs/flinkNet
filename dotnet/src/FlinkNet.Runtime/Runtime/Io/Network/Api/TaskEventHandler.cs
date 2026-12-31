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
using FlinkNet.Runtime.Util.Event;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Io.Network.Api;

/// <summary>The event handler manages <see cref="IEventListener{T}"/> instances and allows to publish events
/// to them.</summary>
public class TaskEventHandler
{
    /// <summary>Listeners for each event type.</summary>
    private readonly Dictionary<Type, HashSet<IEventListener<TaskEvent>>> _listeners = [];

    public void Subscribe(IEventListener<TaskEvent> listener, Type eventType)
    {
        using (Synchronized.On(_listeners))
        {
            if (!_listeners.TryGetValue(eventType, out HashSet<IEventListener<TaskEvent>>? listeners))
            {
                _listeners.Add(eventType, listeners = []);
            }
            listeners.Add(listener);
        }
    }

    /// <summary>Publishes the task event to all subscribed event listeners.</summary>
    /// <param name="event">The event to publish.</param>
    public void Publish(TaskEvent @event)
    {
        using (Synchronized.On(_listeners))
        {
            if (_listeners.TryGetValue(@event.GetType(), out HashSet<IEventListener<TaskEvent>>? listeners))
            {
                foreach (IEventListener<TaskEvent> listener in listeners)
                {
                    listener.OnEvent(@event);
                }
            }
        }
    }
}
