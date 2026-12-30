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

using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Runtime.Io.Network.Partition;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>A view of the given buffers, which records how it is used.</summary>
public sealed class TestingResultSubpartitionView(
    IBufferAvailabilityListener listener, IEnumerable<IBuffer> buffers) : IResultSubpartitionView
{
    private readonly Queue<IBuffer> _buffers = new(buffers);

    private int _sequenceNumber;

    public bool IsReleased => NumReleases > 0;

    public int NumReleases { get; private set; }

    public int BufferSize { get; private set; }

    public Exception? FailureCause { get; set; }

    /// <summary>The subpartition of the next buffer.</summary>
    public int NextSubpartitionId { get; set; }

    public void Add(IBuffer buffer) => _buffers.Enqueue(buffer);

    public BufferAndBacklog? GetNextBuffer() =>
        _buffers.TryDequeue(out IBuffer? buffer)
            ? new BufferAndBacklog(
                buffer,
                _buffers.Count,
                _buffers.TryPeek(out IBuffer? next) ? next.DataType : BufferDataType.None,
                _sequenceNumber++)
            : null;

    public AvailabilityWithBacklog GetAvailabilityAndBacklog(bool isCreditAvailable) =>
        _buffers.TryPeek(out IBuffer? next)
            ? new AvailabilityWithBacklog(isCreditAvailable || next.DataType.IsEvent(), _buffers.Count)
            : new AvailabilityWithBacklog(false, 0);

    public void NotifyDataAvailable() => listener.NotifyDataAvailable(this);

    public void ReleaseAllResources()
    {
        foreach (IBuffer buffer in _buffers)
        {
            buffer.RecycleBuffer();
        }
        _buffers.Clear();
        NumReleases++;
    }

    public void ResumeConsumption() => throw new NotSupportedException();

    public void AcknowledgeAllDataProcessed() => throw new NotSupportedException();

    public Exception? GetFailureCause() => FailureCause;

    public int UnsynchronizedGetNumberOfQueuedBuffers() => _buffers.Count;

    public int GetNumberOfQueuedBuffers() => _buffers.Count;

    public void NotifyNewBufferSize(int newBufferSize) => BufferSize = newBufferSize;

    public int PeekNextBufferSubpartitionId() => NextSubpartitionId;
}
