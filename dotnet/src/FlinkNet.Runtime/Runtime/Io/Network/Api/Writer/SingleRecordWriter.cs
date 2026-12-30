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

/// <summary>The specific delegate implementation for the single output case.</summary>
public class SingleRecordWriter<T> : IRecordWriterDelegate<T>
    where T : IIOReadableWritable
{
    private readonly RecordWriter<T> _recordWriter;

    public SingleRecordWriter(RecordWriter<T> recordWriter)
    {
        ArgumentNullException.ThrowIfNull(recordWriter);
        _recordWriter = recordWriter;
    }

    public void BroadcastEvent(AbstractEvent @event) => _recordWriter.BroadcastEvent(@event);

    public RecordWriter<T> GetRecordWriter(int outputIndex) =>
        outputIndex == 0
            ? _recordWriter
            : throw new ArgumentException(
                "The index should always be 0 for the single record writer delegate.");

    public void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate) =>
        _recordWriter.SetMaxOverdraftBuffersPerGate(maxOverdraftBuffersPerGate);

    public Task GetAvailableFuture() => _recordWriter.GetAvailableFuture();

    public bool IsAvailable() => _recordWriter.IsAvailable();

    public void Dispose()
    {
        _recordWriter.Dispose();
        GC.SuppressFinalize(this);
    }
}
