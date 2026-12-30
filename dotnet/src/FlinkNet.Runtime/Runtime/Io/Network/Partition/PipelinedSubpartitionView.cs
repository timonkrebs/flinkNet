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

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>View over a pipelined in-memory only subpartition.</summary>
public class PipelinedSubpartitionView : IResultSubpartitionView
{
    /// <summary>The subpartition this view belongs to.</summary>
    private readonly PipelinedSubpartition _parent;

    private readonly IBufferAvailabilityListener _availabilityListener;

    /// <summary>Flag indicating whether this view has been released.</summary>
    private int _isReleased;

    public PipelinedSubpartitionView(PipelinedSubpartition parent, IBufferAvailabilityListener listener)
    {
        ArgumentNullException.ThrowIfNull(parent);
        ArgumentNullException.ThrowIfNull(listener);
        _parent = parent;
        _availabilityListener = listener;
    }

    public bool IsReleased => Volatile.Read(ref _isReleased) != 0 || _parent.IsReleased;

    public BufferAndBacklog? GetNextBuffer() => _parent.PollBuffer();

    public void NotifyDataAvailable() => _availabilityListener.NotifyDataAvailable(this);

    public void NotifyPriorityEvent(int priorityBufferNumber) =>
        _availabilityListener.NotifyPriorityEvent(priorityBufferNumber);

    public virtual void ReleaseAllResources()
    {
        if (MarkReleased())
        {
            // The view doesn't hold any resources and the parent cannot be restarted. Therefore,
            // it's OK to notify about consumption as well.
            _parent.OnConsumedSubpartition();
        }
    }

    /// <returns>false if the view was already released</returns>
    private protected bool MarkReleased() => Interlocked.Exchange(ref _isReleased, 1) == 0;

    public void ResumeConsumption() => _parent.ResumeConsumption();

    public void AcknowledgeAllDataProcessed() => _parent.AcknowledgeAllDataProcessed();

    public AvailabilityWithBacklog GetAvailabilityAndBacklog(bool isCreditAvailable) =>
        _parent.GetAvailabilityAndBacklog(isCreditAvailable);

    public Exception? GetFailureCause() =>
        _parent.GetFailureCause() is { } cause ? new ProducerFailedException(cause) : null;

    public int UnsynchronizedGetNumberOfQueuedBuffers() => _parent.UnsynchronizedGetNumberOfQueuedBuffers();

    public int GetNumberOfQueuedBuffers() => _parent.GetNumberOfQueuedBuffers();

    public void NotifyNewBufferSize(int newBufferSize) => _parent.SetBufferSize(newBufferSize);

    public int PeekNextBufferSubpartitionId() => throw new NotSupportedException();

    public override string ToString() =>
        $"{GetType().Name}(index: {_parent.SubpartitionIndex}) "
            + $"of ResultPartition {_parent.Parent.PartitionId}";
}
