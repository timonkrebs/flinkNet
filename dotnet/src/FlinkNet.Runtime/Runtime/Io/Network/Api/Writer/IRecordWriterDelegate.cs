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

using FlinkNet.Core.Io;
using FlinkNet.Runtime.Event;

namespace FlinkNet.Runtime.Io.Network.Api.Writer;

/// <summary>The record writer delegate provides the availability function for task processor, and it might
/// represent a single <see cref="RecordWriter{T}"/> or multiple <see cref="RecordWriter{T}"/> instances in
/// specific implementations.</summary>
public interface IRecordWriterDelegate<T> : IAvailabilityProvider, IDisposable
    where T : IIOReadableWritable
{
    /// <summary>Broadcasts the provided event to all the internal record writer instances.</summary>
    /// <param name="event">the event to be emitted to all the output channels.</param>
    void BroadcastEvent(AbstractEvent @event);

    /// <summary>Returns the internal actual record writer instance based on the output index.</summary>
    /// <param name="outputIndex">the index respective to the record writer instance.</param>
    RecordWriter<T> GetRecordWriter(int outputIndex);

    /// <summary>Sets the max overdraft buffer size of per gate.</summary>
    void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate);
}
