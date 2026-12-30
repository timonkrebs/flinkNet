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

/// <summary>The specific delegate implementation for the multiple outputs case.</summary>
public class MultipleRecordWriters<T> : IRecordWriterDelegate<T>
    where T : IIOReadableWritable
{
    /// <summary>The real record writer instances for this delegate.</summary>
    private readonly IReadOnlyList<RecordWriter<T>> _recordWriters;

    public MultipleRecordWriters(IReadOnlyList<RecordWriter<T>> recordWriters)
    {
        ArgumentNullException.ThrowIfNull(recordWriters);
        _recordWriters = recordWriters;
    }

    public void BroadcastEvent(AbstractEvent @event)
    {
        var exceptions = new List<Exception>();

        foreach (RecordWriter<T> recordWriter in _recordWriters)
        {
            try
            {
                recordWriter.BroadcastEvent(@event);
            }
            catch (IOException e)
            {
                exceptions.Add(e);
            }
        }

        if (exceptions.Count > 0)
        {
            throw new IOException(
                "Could not send event to downstream tasks.",
                exceptions.Count == 1 ? exceptions[0] : new AggregateException(exceptions));
        }
    }

    public RecordWriter<T> GetRecordWriter(int outputIndex) => _recordWriters[outputIndex];

    public void SetMaxOverdraftBuffersPerGate(int maxOverdraftBuffersPerGate)
    {
        foreach (RecordWriter<T> recordWriter in _recordWriters)
        {
            recordWriter.SetMaxOverdraftBuffersPerGate(maxOverdraftBuffersPerGate);
        }
    }

    public Task GetAvailableFuture() =>
        Task.WhenAll(_recordWriters.Select(recordWriter => recordWriter.GetAvailableFuture()));

    public bool IsAvailable()
    {
        foreach (RecordWriter<T> recordWriter in _recordWriters)
        {
            if (!recordWriter.IsAvailable())
            {
                return false;
            }
        }
        return true;
    }

    public void Dispose()
    {
        foreach (RecordWriter<T> recordWriter in _recordWriters)
        {
            recordWriter.Dispose();
        }
        GC.SuppressFinalize(this);
    }
}
