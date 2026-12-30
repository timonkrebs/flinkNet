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

/// <summary>The specific delegate implementation for the non output case like sink task.</summary>
public class NonRecordWriter<T> : IRecordWriterDelegate<T>
    where T : IIOReadableWritable
{
    public void BroadcastEvent(AbstractEvent @event)
    {
    }

    public RecordWriter<T> GetRecordWriter(int outputIndex) =>
        throw new NotSupportedException("No record writer instance.");

    public void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate)
    {
    }

    public Task GetAvailableFuture() => throw new NotSupportedException("No record writer instance.");

    public bool IsAvailable() => true;

    public void Dispose() => GC.SuppressFinalize(this);
}
