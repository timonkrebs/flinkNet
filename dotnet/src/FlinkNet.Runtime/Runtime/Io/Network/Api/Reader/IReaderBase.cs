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
using FlinkNet.Runtime.Util.Event;

namespace FlinkNet.Runtime.Io.Network.Api.Reader;

/// <summary>The basic API for every reader.</summary>
public interface IReaderBase
{
    /// <summary>Whether the reader has consumed the input.</summary>
    bool IsFinished { get; }

    // ------------------------------------------------------------------------
    // Task events
    // ------------------------------------------------------------------------

    void SendTaskEvent(TaskEvent @event);

    void RegisterTaskEventListener(IEventListener<TaskEvent> listener, Type eventType);

    // ------------------------------------------------------------------------
    // Iterations
    // ------------------------------------------------------------------------

    void SetIterativeReader();

    void StartNextSuperstep();

    bool HasReachedEndOfSuperstep { get; }
}
