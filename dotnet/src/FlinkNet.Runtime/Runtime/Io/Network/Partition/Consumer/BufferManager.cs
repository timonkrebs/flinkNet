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

using FlinkNet.Annotations;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network.Buffers;
using FlinkNet.Util;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Io.Network.Partition.Consumer;

/// <summary>
/// The general buffer manager used by <see cref="InputChannel"/> to request/recycle exclusive or floating
/// buffers.
///
/// <para>PORT NOTE: the methods that only channels to other machines use follow with them.</para>
/// </summary>
public class BufferManager : IBufferListener, IBufferRecycler
{
    /// <summary>The current available floating buffers from the fixed buffer pool. It is also the lock of
    /// this class.</summary>
    private readonly Queue<IBuffer> _floatingBuffers = new();

    /// <summary>The current available exclusive buffers from the global buffer pool.</summary>
    private readonly Queue<IBuffer> _exclusiveBuffers = new();

    /// <summary>The buffer provider for requesting exclusive buffers.</summary>
    private readonly IMemorySegmentProvider _globalPool;

    /// <summary>The input channel to own this buffer manager.</summary>
    private readonly InputChannel _inputChannel;

    /// <summary>The tag indicates whether it is waiting for additional floating buffers from the buffer
    /// pool.</summary>
    private bool _isWaitingForFloatingBuffers;

    /// <summary>The total number of required buffers for the respective input channel.</summary>
    private int _numRequiredBuffers;

    public BufferManager(IMemorySegmentProvider globalPool, InputChannel inputChannel, int numRequiredBuffers)
    {
        ArgumentNullException.ThrowIfNull(globalPool);
        ArgumentNullException.ThrowIfNull(inputChannel);
        ArgumentOutOfRangeException.ThrowIfNegative(numRequiredBuffers);
        _globalPool = globalPool;
        _inputChannel = inputChannel;
        _numRequiredBuffers = numRequiredBuffers;
    }

    // ------------------------------------------------------------------------
    // Buffer request
    // ------------------------------------------------------------------------

    internal IBuffer? RequestBuffer()
    {
        using (Synchronized.On(_floatingBuffers))
        {
            // decrease the number of buffers require to avoid the possibility of
            // allocating more than required buffers after the buffer is taken
            --_numRequiredBuffers;
            return TakeBuffer();
        }
    }

    internal IBuffer RequestBufferBlocking()
    {
        using (Synchronized.On(_floatingBuffers))
        {
            while (true)
            {
                if (TakeBuffer() is { } available)
                {
                    return available;
                }

                if (_inputChannel.IsReleased)
                {
                    throw new CancelTaskException(
                        $"Input channel [{_inputChannel.ChannelInfo}] has already been released.");
                }
                if (!_isWaitingForFloatingBuffers)
                {
                    IBufferPool bufferPool = _inputChannel.InputGate.BufferPool;
                    if (bufferPool.RequestBuffer() is { } buffer)
                    {
                        return buffer;
                    }
                    if (ShouldContinueRequest(bufferPool))
                    {
                        continue;
                    }
                }

                Monitor.Wait(_floatingBuffers);
            }
        }
    }

    private bool ShouldContinueRequest(IBufferPool bufferPool)
    {
        if (bufferPool.AddBufferListener(this))
        {
            _isWaitingForFloatingBuffers = true;
            _numRequiredBuffers = 1;
            return false;
        }
        return bufferPool.IsDestroyed
            ? throw new CancelTaskException("Local buffer pool has already been released.")
            : true;
    }

    /// <summary>Requests exclusive buffers from the provider.</summary>
    internal void RequestExclusiveBuffers(int numExclusiveBuffers)
    {
        if (numExclusiveBuffers < 0)
        {
            throw new ArgumentException("Num exclusive buffers must be non-negative.");
        }
        if (numExclusiveBuffers == 0)
        {
            return;
        }

        IReadOnlyCollection<MemorySegment> segments =
            _globalPool.RequestUnpooledMemorySegments(numExclusiveBuffers);
        using (Synchronized.On(_floatingBuffers))
        {
            // AddExclusiveBuffer may release the previously allocated floating buffer, which requires the
            // caller to recycle these released floating buffers. There should be no floating buffers that
            // have been allocated before the exclusive buffers are initialized, so here only a simple
            // assertion is required
            if (_floatingBuffers.Count > 0)
            {
                throw new InvalidOperationException(
                    "Bug in buffer allocation logic: floating buffer is allocated before exclusive buffers "
                        + "are initialized.");
            }
            if (!_inputChannel.IsReleased)
            {
                foreach (MemorySegment segment in segments)
                {
                    AddExclusiveBuffer(segment);
                }
                return;
            }
        }

        // PORT NOTE: the channel can be released by the thread that cancels the task, while another thread
        // requests the buffers. In Java, these buffers are lost.
        _globalPool.RecycleUnpooledMemorySegments(segments);
    }

    private int TryRequestBuffers()
    {
        int numRequestedBuffers = 0;
        while (GetAvailableBufferSize() < _numRequiredBuffers && !_isWaitingForFloatingBuffers)
        {
            IBufferPool bufferPool = _inputChannel.InputGate.BufferPool;
            if (bufferPool.RequestBuffer() is { } buffer)
            {
                _floatingBuffers.Enqueue(buffer);
                numRequestedBuffers++;
            }
            else if (bufferPool.AddBufferListener(this))
            {
                _isWaitingForFloatingBuffers = true;
                break;
            }
        }
        return numRequestedBuffers;
    }

    // ------------------------------------------------------------------------
    // Buffer recycle
    // ------------------------------------------------------------------------

    /// <summary>Exclusive buffer is recycled to this channel manager directly and it may trigger return extra
    /// floating buffer based on the number of required buffers.</summary>
    /// <param name="segment">The exclusive segment of this channel.</param>
    public void Recycle(MemorySegment segment)
    {
        IBuffer? releasedFloatingBuffer;
        using (Synchronized.On(_floatingBuffers))
        {
            try
            {
                // Similar to NotifyBufferAvailable(), make sure that we never add a buffer
                // after channel released all buffers via ReleaseAllBuffers().
                if (_inputChannel.IsReleased)
                {
                    _globalPool.RecycleUnpooledMemorySegments([segment]);
                    return;
                }
                releasedFloatingBuffer = AddExclusiveBuffer(segment);
            }
            finally
            {
                Monitor.PulseAll(_floatingBuffers);
            }
        }

        if (releasedFloatingBuffer is not null)
        {
            releasedFloatingBuffer.RecycleBuffer();
        }
        else
        {
            _inputChannel.NotifyBufferAvailable(1);
        }
    }

    internal void ReleaseFloatingBuffers()
    {
        List<IBuffer> buffers;
        using (Synchronized.On(_floatingBuffers))
        {
            _numRequiredBuffers = 0;
            buffers = [.. _floatingBuffers];
            _floatingBuffers.Clear();
        }

        // recycle all buffers out of the synchronization block to avoid dead lock
        buffers.ForEach(buffer => buffer.RecycleBuffer());
    }

    /// <summary>Recycles all the exclusive and floating buffers from the given buffer queue.</summary>
    internal void ReleaseAllBuffers(IEnumerable<IBuffer> buffers)
    {
        // Gather all exclusive buffers and recycle them to global pool in batch, because
        // we do not want to trigger redistribution of buffers after each recycle.
        var exclusiveRecyclingSegments = new List<MemorySegment>();

        var recycleActions = new List<Action>();
        foreach (IBuffer buffer in buffers)
        {
            if (buffer.Recycler == this)
            {
                exclusiveRecyclingSegments.Add(buffer.MemorySegment);
            }
            else
            {
                recycleActions.Add(buffer.RecycleBuffer);
            }
        }

        using (Synchronized.On(_floatingBuffers))
        {
            // The floating buffer is recycled to local buffer pool directly, and the exclusive buffer
            // will be gathered to return to global buffer pool later.
            while (_floatingBuffers.TryDequeue(out IBuffer? buffer))
            {
                recycleActions.Add(buffer.RecycleBuffer);
            }
            while (_exclusiveBuffers.TryDequeue(out IBuffer? buffer))
            {
                exclusiveRecyclingSegments.Add(buffer.MemorySegment);
            }
            Monitor.PulseAll(_floatingBuffers);
        }

        if (exclusiveRecyclingSegments.Count > 0)
        {
            recycleActions.Add(() => _globalPool.RecycleUnpooledMemorySegments(exclusiveRecyclingSegments));
        }
        IOUtils.RunAll(recycleActions);
    }

    // ------------------------------------------------------------------------
    // Buffer listener notification
    // ------------------------------------------------------------------------

    /// <summary>The buffer pool notifies this listener of an available floating buffer. If the listener is
    /// released or currently does not need extra buffers, the buffer should be returned to the buffer pool.
    /// Otherwise, the buffer will be added to the available buffers.</summary>
    /// <param name="buffer">Buffer that becomes available in buffer pool.</param>
    /// <returns>true if the buffer is accepted by this listener.</returns>
    public bool NotifyBufferAvailable(IBuffer buffer)
    {
        // Assuming two channels with respective buffer managers as listeners inside LocalBufferPool.
        // While canceler thread calling ch1.ReleaseAllResources, it might trigger bm2.NotifyBufferAvailable.
        // Concurrently if task thread is recycling exclusive buffer, it might trigger
        // bm1.NotifyBufferAvailable. Then these two threads will both occupy the respective lock and wait for
        // other side's lock to cause deadlock. So we check the IsReleased state out of synchronized to
        // resolve it.
        if (_inputChannel.IsReleased)
        {
            return false;
        }

        bool isBufferUsed = false;
        try
        {
            int numBuffers;
            using (Synchronized.On(_floatingBuffers))
            {
                if (!_isWaitingForFloatingBuffers)
                {
                    throw new InvalidOperationException(
                        "This channel should be waiting for floating buffers.");
                }
                _isWaitingForFloatingBuffers = false;

                // Important: make sure that we never add a buffer after ReleaseAllBuffers()
                // released all buffers. Following scenarios exist:
                // 1) ReleaseAllBuffers() already released the available buffers
                // -> while IsReleased is set correctly in InputChannel
                // 2) ReleaseAllBuffers() did not yet release the available buffers
                // -> we may or may not have set IsReleased yet but will always wait for the
                // lock to release buffers
                if (_inputChannel.IsReleased || GetAvailableBufferSize() >= _numRequiredBuffers)
                {
                    return false;
                }

                _floatingBuffers.Enqueue(buffer);
                isBufferUsed = true;
                numBuffers = 1 + TryRequestBuffers();
                Monitor.PulseAll(_floatingBuffers);
            }

            _inputChannel.NotifyBufferAvailable(numBuffers);
        }
        catch (Exception e)
        {
            _inputChannel.SetError(e);
        }

        return isBufferUsed;
    }

    public void NotifyBufferDestroyed()
    {
        // Nothing to do actually.
    }

    // ------------------------------------------------------------------------
    // Available buffers. The caller holds the lock.
    // ------------------------------------------------------------------------

    [VisibleForTesting]
    internal int GetNumberOfAvailableBuffers()
    {
        using (Synchronized.On(_floatingBuffers))
        {
            return GetAvailableBufferSize();
        }
    }

    private int GetAvailableBufferSize() => _floatingBuffers.Count + _exclusiveBuffers.Count;

    /// <summary>Adds an exclusive buffer (back) into the queue and releases one floating buffer if the number
    /// of available buffers in queue is more than the required amount. If floating buffer is released, the
    /// total amount of available buffers after adding this exclusive buffer has not changed, and no new
    /// buffers are available. The caller is responsible for recycling the release/returned floating
    /// buffer.</summary>
    /// <returns>An released floating buffer, may be null if the number of required buffers is not
    /// met.</returns>
    private IBuffer? AddExclusiveBuffer(MemorySegment segment)
    {
        _exclusiveBuffers.Enqueue(new NetworkBuffer(segment, this));
        return GetAvailableBufferSize() > _numRequiredBuffers
            && _floatingBuffers.TryDequeue(out IBuffer? buffer)
                ? buffer
                : null;
    }

    /// <summary>Takes the floating buffer first in order to make full use of floating buffers
    /// reasonably.</summary>
    /// <returns>An available floating or exclusive buffer, may be null if there is none.</returns>
    private IBuffer? TakeBuffer() =>
        _floatingBuffers.TryDequeue(out IBuffer? buffer) || _exclusiveBuffers.TryDequeue(out buffer)
            ? buffer
            : null;
}
