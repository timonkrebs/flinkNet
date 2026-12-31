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
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Partition;

/// <summary>
/// A wrapper to union the output from multiple <see cref="IResultSubpartitionView"/>s. This class provides
/// the following guarantees to the output buffers.
///
/// <list type="bullet">
///   <item>Each output buffer corresponds to a buffer in one of the subpartitions.</item>
///   <item>Buffers in the same subpartition are output without their order changed.</item>
///   <item>If a record is split and placed into multiple adjacent buffers due to the capacity limit of the
///   buffer, these buffers will be output consecutively without the entry of buffers from other
///   subpartitions in between.</item>
/// </list>
/// </summary>
public class UnionResultSubpartitionView(IBufferAvailabilityListener availabilityListener, int numTotalViews)
    : IResultSubpartitionView, IBufferAvailabilityListener
{
    /// <summary>The maximum number of buffers to be cached in an instance of this class.</summary>
    private const int CacheCapacity = 10;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(UnionResultSubpartitionView));

    private readonly object _lock = new();

    /// <summary>All the <see cref="IResultSubpartitionView"/>s managed by this class, with their
    /// subpartitions.</summary>
    private readonly Dictionary<IResultSubpartitionView, int> _allViews = [];

    /// <summary>All the <see cref="IResultSubpartitionView"/>s that have data available.</summary>
    private readonly RoundRobinSubpartitionSelector<IResultSubpartitionView> _availableViews = new();

    /// <summary>A queue containing buffers cached from the wrapped subpartition views, and the subpartition
    /// where each buffer comes from. Cache is used to provide the data type of the next buffer and an
    /// estimation of the backlog, as required by <see cref="BufferAndBacklog"/>.</summary>
    private readonly Queue<(IBuffer Buffer, int Subpartition)> _cachedBuffers = new();

    /// <summary>A collection storing views that have triggered
    /// <see cref="NotifyDataAvailable(IResultSubpartitionView)"/> without <see cref="NotifyViewCreated"/>.
    /// This is used to resolve the race condition between these two methods.</summary>
    private readonly HashSet<IResultSubpartitionView> _unregisteredAvailableViews = [];

    private bool _isReleased;

    private int _sequenceNumber;

    public bool IsReleased
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _isReleased;
            }
        }
    }

    public void NotifyViewCreated(int subpartitionId, IResultSubpartitionView view)
    {
        using (Synchronized.On(_lock))
        {
            _allViews.Add(view, subpartitionId);
            if (_allViews.Count == numTotalViews)
            {
                foreach (IResultSubpartitionView unregisteredAvailableView in _unregisteredAvailableViews)
                {
                    NotifyDataAvailable(unregisteredAvailableView);
                }
                _unregisteredAvailableViews.Clear();
            }
        }
    }

    public int PeekNextBufferSubpartitionId()
    {
        using (Synchronized.On(_lock))
        {
            CacheBuffer();
            return _cachedBuffers.TryPeek(out (IBuffer Buffer, int Subpartition) next)
                ? next.Subpartition
                : -1;
        }
    }

    public BufferAndBacklog? GetNextBuffer()
    {
        using (Synchronized.On(_lock))
        {
            CacheBuffer();

            if (!_cachedBuffers.TryDequeue(out (IBuffer Buffer, int Subpartition) buffer))
            {
                return null;
            }

            return new BufferAndBacklog(
                buffer.Buffer,
                _cachedBuffers.Count,
                _cachedBuffers.TryPeek(out (IBuffer Buffer, int Subpartition) next)
                    ? next.Buffer.DataType
                    : BufferDataType.None,
                _sequenceNumber++);
        }
    }

    private void CacheBuffer()
    {
        // PORT NOTE: Java would continue to cache buffers of released views, and nobody would recycle them.
        while (!_isReleased && _cachedBuffers.Count < CacheCapacity)
        {
            IResultSubpartitionView? currentView = _availableViews.GetNextSubpartitionToConsume();
            if (currentView is null)
            {
                break;
            }

            BufferAndBacklog? buffer = currentView.GetNextBuffer();
            if (buffer is null)
            {
                _availableViews.MarkLastConsumptionStatus(isDataAvailable: false, isPartialRecord: false);
                if (!_availableViews.IsMoreSubpartitionSwitchable)
                {
                    break;
                }
                continue;
            }

            _availableViews.MarkLastConsumptionStatus(
                isDataAvailable: true, buffer.Buffer.DataType.IsPartialRecord());
            _cachedBuffers.Enqueue((buffer.Buffer, _allViews[currentView]));
        }
    }

    public void NotifyDataAvailable() =>
        // This method should not be exposed in any form.
        throw new NotSupportedException("Method should never be called.");

    public void NotifyDataAvailable(IResultSubpartitionView view)
    {
        using (Synchronized.On(_lock))
        {
            if (!_allViews.ContainsKey(view))
            {
                _unregisteredAvailableViews.Add(view);
                return;
            }

            if (!_availableViews.NotifyDataAvailable(view) || _cachedBuffers.Count > 0)
            {
                // The availabilityListener has already been notified.
                return;
            }

            if (_allViews.Count < numTotalViews)
            {
                // Only notify availability after all views have been successfully created.
                return;
            }

            CacheBuffer();

            if (_cachedBuffers.Count == 0)
            {
                return;
            }
        }

        availabilityListener.NotifyDataAvailable(this);
    }

    public void NotifyPriorityEvent(int priorityBufferNumber) =>
        // Only used by pipelined shuffle, which is not supported by this class yet.
        throw new NotSupportedException("Method should never be called.");

    public void ReleaseAllResources()
    {
        using (Synchronized.On(_lock))
        {
            foreach (IResultSubpartitionView view in _allViews.Keys)
            {
                view.ReleaseAllResources();
            }
            _allViews.Clear();

            foreach (IResultSubpartitionView view in _unregisteredAvailableViews)
            {
                view.ReleaseAllResources();
            }
            _unregisteredAvailableViews.Clear();

            foreach ((IBuffer buffer, _) in _cachedBuffers)
            {
                buffer.RecycleBuffer();
            }
            _cachedBuffers.Clear();
            _isReleased = true;
        }
    }

    public void ResumeConsumption() =>
        // Only used by pipelined shuffle, which is not supported by this class yet.
        throw new NotSupportedException("Method should never be called.");

    public void AcknowledgeAllDataProcessed() =>
        // Not used by tiered hybrid shuffle, which is not supported by this class yet.
        throw new NotSupportedException("Method should never be called.");

    public Exception? GetFailureCause()
    {
        Exception? cause = null;
        using (Synchronized.On(_lock))
        {
            foreach (IResultSubpartitionView view in _allViews.Keys)
            {
                if (view.GetFailureCause() is { } failureCause)
                {
                    cause = failureCause;
                    Log.LogError("{Cause}", cause);
                }
            }
        }
        return cause;
    }

    public AvailabilityWithBacklog GetAvailabilityAndBacklog(bool isCreditAvailable)
    {
        using (Synchronized.On(_lock))
        {
            CacheBuffer();

            if (!_cachedBuffers.TryPeek(out (IBuffer Buffer, int Subpartition) next))
            {
                return new AvailabilityWithBacklog(false, 0);
            }

            return new AvailabilityWithBacklog(
                isCreditAvailable || next.Buffer.DataType.IsEvent(),
                _cachedBuffers.Count(cached => cached.Buffer.DataType.IsBuffer()));
        }
    }

    public int UnsynchronizedGetNumberOfQueuedBuffers() => _cachedBuffers.Count;

    public int GetNumberOfQueuedBuffers()
    {
        using (Synchronized.On(_lock))
        {
            return _cachedBuffers.Count;
        }
    }

    public void NotifyNewBufferSize(int newBufferSize)
    {
        using (Synchronized.On(_lock))
        {
            foreach (IResultSubpartitionView view in _allViews.Keys)
            {
                view.NotifyNewBufferSize(newBufferSize);
            }
        }
    }
}
