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

using System.Diagnostics;
using System.Globalization;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Runtime.Execution;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// A buffer pool used to manage a number of <see cref="IBuffer"/> instances from the
/// <see cref="NetworkBufferPool"/>.
///
/// <para>Buffer requests are mediated to the network buffer pool to ensure deadlock free operation of the
/// network stack by limiting the number of buffers per local buffer pool. It also implements the default
/// mechanism for buffer recycling, which ensures that every buffer is ultimately returned to the network
/// buffer pool.</para>
///
/// <para>The size of this pool can be dynamically changed at runtime (<see cref="SetNumBuffers"/>). It will
/// then lazily return the required number of buffers to the <see cref="NetworkBufferPool"/> to match its new
/// size.</para>
///
/// <para>New buffers can be requested only when the number of requested segments is less than
/// <see cref="NumBuffers"/> + <see cref="MaxOverdraftBuffersPerGate"/>. In other words, all buffers exceeding
/// the current pool size will be dynamically regarded as overdraft buffers.</para>
///
/// <para>Availability is defined as returning a non-overdraft segment on a subsequent
/// <see cref="RequestBuffer"/>/ <see cref="RequestBufferBuilder()"/> and having a non-blocking
/// <see cref="RequestBufferBuilderBlocking(int)"/>. In particular,</para>
///
/// <list type="bullet">
///   <item><description>There is at least one available memory segment.</description></item>
///   <item><description>No subpartitions has reached the maximum number of buffers per
///   channel.</description></item>
/// </list>
///
/// <para>To ensure this contract, the implementation eagerly fetches additional memory segments from
/// <see cref="NetworkBufferPool"/> as long as it hasn't reached <see cref="NumBuffers"/> or one subpartition
/// reached the quota.</para>
/// </summary>
public sealed class LocalBufferPool : IBufferPool
{
    private const int UnknownChannel = -1;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(LocalBufferPool));

    /// <summary>Global network buffer pool to get buffers from.</summary>
    private readonly NetworkBufferPool _networkBufferPool;

    /// <summary>
    /// The currently available memory segments. These are segments, which have been requested from the
    /// network buffer pool and are currently not handed out as buffer instances.
    ///
    /// <para>The queue is also the lock for all fields that change.</para>
    ///
    /// <para><b>BEWARE:</b> Take special care with the interactions between this lock and locks acquired
    /// before entering this class vs. locks being acquired during calls to external code inside this class,
    /// e.g. with the queue of <c>BufferManager</c> via the <see cref="_registeredListeners"/>
    /// callback.</para>
    /// </summary>
    private readonly Queue<MemorySegment> _availableMemorySegments = new();

    /// <summary>Buffer availability listeners, which need to be notified when a buffer becomes available.
    /// Listeners can only be registered at a time/state where no buffer instance was available.</summary>
    private readonly Queue<IBufferListener> _registeredListeners = new();

    private readonly int _maxBuffersPerChannel;

    private readonly int[] _subpartitionBuffersCount;

    private readonly SubpartitionBufferRecycler[] _subpartitionBufferRecyclers;

    private readonly AvailabilityHelper _availabilityHelper = new();

    /// <summary>The current size of this pool.</summary>
    private int _currentPoolSize;

    /// <summary>Number of all memory segments, which have been requested from the network buffer pool and are
    /// somehow referenced through this pool (e.g. wrapped in buffer instances or as available
    /// segments).</summary>
    private int _numberOfRequestedMemorySegments;

    private int _unavailableSubpartitionsCount;

    private volatile int _maxOverdraftBuffersPerGate;

    private bool _isDestroyed;

    /// <summary>Indicates whether this pool has requested to be notified on the next time that global pool
    /// becoming available, so it can then request buffer from the global pool.</summary>
    private bool _requestingNotificationOfGlobalPoolAvailable;

    /// <summary>
    /// Local buffer pool based on the given <paramref name="networkBufferPool"/> with a minimal and maximal
    /// number of network buffers being available.
    /// </summary>
    /// <param name="networkBufferPool">global network buffer pool to get buffers from</param>
    /// <param name="numberOfRequiredMemorySegments">minimum number of network buffers</param>
    /// <param name="maxNumberOfMemorySegments">maximum number of network buffers to allocate</param>
    /// <param name="numberOfSubpartitions">number of subpartitions</param>
    /// <param name="maxBuffersPerChannel">maximum number of buffers to use for each channel</param>
    /// <param name="maxOverdraftBuffersPerGate">maximum number of overdraft buffers to use for each
    /// gate</param>
    internal LocalBufferPool(
        NetworkBufferPool networkBufferPool,
        int numberOfRequiredMemorySegments,
        int maxNumberOfMemorySegments = int.MaxValue,
        int numberOfSubpartitions = 0,
        int maxBuffersPerChannel = int.MaxValue,
        int maxOverdraftBuffersPerGate = 0)
    {
        Check(
            numberOfRequiredMemorySegments > 0,
            "Required number of memory segments ({0}) should be larger than 0.",
            numberOfRequiredMemorySegments);

        Check(
            maxNumberOfMemorySegments >= numberOfRequiredMemorySegments,
            "Maximum number of memory segments ({0}) should not be smaller than minimum ({1}).",
            maxNumberOfMemorySegments,
            numberOfRequiredMemorySegments);

        Log.LogDebug(
            "Using a local buffer pool with {MinBuffers}-{MaxBuffers} buffers",
            numberOfRequiredMemorySegments,
            maxNumberOfMemorySegments);

        _networkBufferPool = networkBufferPool;
        NumberOfRequiredMemorySegments = numberOfRequiredMemorySegments;
        _currentPoolSize = numberOfRequiredMemorySegments;
        MaxNumberOfMemorySegments = maxNumberOfMemorySegments;

        if (numberOfSubpartitions > 0)
        {
            Check(
                maxBuffersPerChannel > 0,
                "Maximum number of buffers for each channel ({0}) should be larger than 0.",
                maxBuffersPerChannel);
            Check(
                maxOverdraftBuffersPerGate >= 0,
                "Maximum number of overdraft buffers for each gate ({0}) should not be less than 0.",
                maxOverdraftBuffersPerGate);
        }

        _subpartitionBuffersCount = new int[numberOfSubpartitions];
        _subpartitionBufferRecyclers = new SubpartitionBufferRecycler[numberOfSubpartitions];
        for (int i = 0; i < _subpartitionBufferRecyclers.Length; i++)
        {
            _subpartitionBufferRecyclers[i] = new SubpartitionBufferRecycler(i, this);
        }
        _maxBuffersPerChannel = maxBuffersPerChannel;
        _maxOverdraftBuffersPerGate = maxOverdraftBuffersPerGate;

        // Lock is only taken, because CheckAndUpdateAvailability asserts it. It's a small penalty for thread
        // safety.
        using (Synchronized.On(_availableMemorySegments))
        {
            CheckAndUpdateAvailability();
        }

        static void Check(bool condition, string message, params object[] arguments)
        {
            if (!condition)
            {
                throw new ArgumentException(
                    string.Format(CultureInfo.InvariantCulture, message, arguments));
            }
        }
    }

    // ------------------------------------------------------------------------
    // Properties
    // ------------------------------------------------------------------------

    public bool IsDestroyed
    {
        get
        {
            using (Synchronized.On(_availableMemorySegments))
            {
                return _isDestroyed;
            }
        }
    }

    public int NumberOfRequiredMemorySegments { get; }

    public int MaxNumberOfMemorySegments { get; }

    /// <summary>
    /// Estimates the number of requested buffers.
    /// </summary>
    /// <returns>the same value as <see cref="MaxNumberOfMemorySegments"/> for bounded pools. For unbounded
    /// pools it returns an approximation based upon
    /// <see cref="NumberOfRequiredMemorySegments"/></returns>
    public int EstimatedNumberOfRequestedMemorySegments =>
        MaxNumberOfMemorySegments < NetworkBufferPool.UnboundedPoolSize
            ? MaxNumberOfMemorySegments
            : NumberOfRequiredMemorySegments * 2;

    public int NumberOfRequestedMemorySegments
    {
        get
        {
            using (Synchronized.On(_availableMemorySegments))
            {
                return _numberOfRequestedMemorySegments;
            }
        }
    }

    public int NumberOfAvailableMemorySegments
    {
        get
        {
            using (Synchronized.On(_availableMemorySegments))
            {
                return _availableMemorySegments.Count;
            }
        }
    }

    public int NumBuffers
    {
        get
        {
            using (Synchronized.On(_availableMemorySegments))
            {
                return _currentPoolSize;
            }
        }
    }

    public int MaxOverdraftBuffersPerGate
    {
        get => _maxOverdraftBuffersPerGate;
        set => _maxOverdraftBuffersPerGate = value;
    }

    /// <inheritdoc cref="IBufferPool.BestEffortGetNumOfUsedBuffers"/>
    /// <remarks>This method reads the numbers without the lock by design.</remarks>
    public int BestEffortGetNumOfUsedBuffers() =>
        Math.Max(0, Volatile.Read(ref _numberOfRequestedMemorySegments) - _availableMemorySegments.Count);

    /// <inheritdoc cref="IBufferPool.GetBuffersCountUnsafe"/>
    /// <remarks>This method reads the number without the lock by design.</remarks>
    public int GetBuffersCountUnsafe(int targetChannel) =>
        Volatile.Read(ref _subpartitionBuffersCount[targetChannel]);

    public Task GetAvailableFuture() => _availabilityHelper.GetAvailableFuture();

    /// <inheritdoc cref="IAvailabilityProvider.IsAvailable"/>
    public bool IsAvailable() => _availabilityHelper.IsAvailable();

    // ------------------------------------------------------------------------
    // Requests
    // ------------------------------------------------------------------------

    public void ReserveSegments(int numberOfSegmentsToReserve)
    {
        if (numberOfSegmentsToReserve > NumberOfRequiredMemorySegments)
        {
            throw new ArgumentException("Can not reserve more segments than number of required segments.");
        }

        TaskCompletionSource? toNotify = null;
        using (Synchronized.On(_availableMemorySegments))
        {
            CheckDestroyed();

            int missing = numberOfSegmentsToReserve - _numberOfRequestedMemorySegments;
            if (missing > 0)
            {
                IReadOnlyCollection<MemorySegment> segments =
                    _networkBufferPool.RequestPooledMemorySegmentsBlocking(missing);
                foreach (MemorySegment segment in segments)
                {
                    _availableMemorySegments.Enqueue(segment);
                }
                toNotify = _availabilityHelper.GetUnavailableToResetAvailable();
            }
        }
        FutureUtils.Complete(toNotify);
    }

    public IBuffer? RequestBuffer() =>
        RequestMemorySegment() is { } memorySegment ? new NetworkBuffer(memorySegment, this) : null;

    public BufferBuilder? RequestBufferBuilder() => RequestBufferBuilder(UnknownChannel);

    public BufferBuilder? RequestBufferBuilder(int targetChannel) =>
        RequestMemorySegment(targetChannel) is { } memorySegment
            ? ToBufferBuilder(memorySegment, targetChannel)
            : null;

    public BufferBuilder RequestBufferBuilderBlocking() => RequestBufferBuilderBlocking(UnknownChannel);

    public BufferBuilder RequestBufferBuilderBlocking(int targetChannel) =>
        ToBufferBuilder(RequestMemorySegmentBlocking(targetChannel), targetChannel);

    public MemorySegment? RequestMemorySegment() => RequestMemorySegment(UnknownChannel);

    public MemorySegment RequestMemorySegmentBlocking() => RequestMemorySegmentBlocking(UnknownChannel);

    private BufferBuilder ToBufferBuilder(MemorySegment memorySegment, int targetChannel)
    {
        IBufferRecycler recycler =
            targetChannel == UnknownChannel ? this : _subpartitionBufferRecyclers[targetChannel];
        return new BufferBuilder(memorySegment, recycler);
    }

    private MemorySegment RequestMemorySegmentBlocking(int targetChannel)
    {
        while (true)
        {
            if (RequestMemorySegment(targetChannel) is { } segment)
            {
                return segment;
            }

            // wait until available
            // PORT NOTE: the loop is needed because .NET can miss to wake up this thread, if the one that
            // completes the future is interrupted in the same moment.
            Task available = GetAvailableFuture();
            while (!available.Wait(TimeSpan.FromSeconds(1)))
            {
            }
        }
    }

    private MemorySegment? RequestMemorySegment(int targetChannel)
    {
        using (Synchronized.On(_availableMemorySegments))
        {
            CheckDestroyed();

            if (!_availableMemorySegments.TryDequeue(out MemorySegment? segment) && IsRequestedSizeReached())
            {
                // Only when the buffer request reaches the upper limit(i.e. current pool size), requests an
                // overdraft buffer.
                segment = RequestOverdraftMemorySegmentFromGlobal();
            }

            if (segment is null)
            {
                return null;
            }

            if (targetChannel != UnknownChannel
                && ++_subpartitionBuffersCount[targetChannel] == _maxBuffersPerChannel)
            {
                _unavailableSubpartitionsCount++;
            }

            CheckAndUpdateAvailability();
            return segment;
        }
    }

    private void CheckDestroyed()
    {
        if (_isDestroyed)
        {
            throw new CancelTaskException("Buffer pool has already been destroyed.");
        }
    }

    private bool RequestMemorySegmentFromGlobal()
    {
        Debug.Assert(Monitor.IsEntered(_availableMemorySegments));

        if (!IsRequestedSizeReached() && RequestPooledMemorySegment() is { } segment)
        {
            _availableMemorySegments.Enqueue(segment);
            return true;
        }
        return false;
    }

    private MemorySegment? RequestOverdraftMemorySegmentFromGlobal()
    {
        Debug.Assert(Monitor.IsEntered(_availableMemorySegments));

        // if overdraft buffers(i.e. buffers exceeding poolSize) is greater than or equal to
        // maxOverdraftBuffersPerGate, no new buffer can be requested.
        return _numberOfRequestedMemorySegments - _currentPoolSize >= _maxOverdraftBuffersPerGate
            ? null
            : RequestPooledMemorySegment();
    }

    private MemorySegment? RequestPooledMemorySegment()
    {
        if (_isDestroyed)
        {
            throw new InvalidOperationException(
                "Destroyed buffer pools should never acquire segments - this will lead to buffer leaks.");
        }

        MemorySegment? segment = _networkBufferPool.RequestPooledMemorySegment();
        if (segment is not null)
        {
            _numberOfRequestedMemorySegments++;
        }
        return segment;
    }

    // ------------------------------------------------------------------------
    // Availability
    // ------------------------------------------------------------------------

    /// <summary>
    /// Tries to obtain a buffer from global pool as soon as one pool is available. Note that multiple
    /// <see cref="LocalBufferPool"/>s might wait on the future of the global pool, hence this method
    /// double-check if a new buffer is really needed at the time it becomes available.
    /// </summary>
    private void RequestMemorySegmentFromGlobalWhenAvailable()
    {
        Debug.Assert(Monitor.IsEntered(_availableMemorySegments));

        if (_requestingNotificationOfGlobalPoolAvailable)
        {
            throw new InvalidOperationException(
                "local buffer pool is already in the state of requesting memory segment from global when it "
                    + "is available.");
        }
        _requestingNotificationOfGlobalPoolAvailable = true;
        // PORT NOTE: if several pools wait, the one that has waited the longest gets the memory first. In
        // Java, the order is not defined, and in practice it is the other way round.
        FutureUtils.AssertNoException(
            FutureUtils.ThenRun(_networkBufferPool.GetAvailableFuture(), OnGlobalPoolAvailable));
    }

    private void OnGlobalPoolAvailable()
    {
        TaskCompletionSource? toNotify;
        using (Synchronized.On(_availableMemorySegments))
        {
            _requestingNotificationOfGlobalPoolAvailable = false;
            if (_isDestroyed || _availabilityHelper.IsApproximatelyAvailable())
            {
                // there is currently no benefit to obtain buffer from global; give other pools precedent
                return;
            }

            // Check availability and potentially request the memory segment. The call may also result in
            // invoking RequestMemorySegmentFromGlobalWhenAvailable again if no segment could be fetched
            // because of concurrent requests from different LocalBufferPools.
            toNotify = CheckAndUpdateAvailability();
        }
        FutureUtils.Complete(toNotify);
    }

    private bool ShouldBeAvailable()
    {
        Debug.Assert(Monitor.IsEntered(_availableMemorySegments));
        return _availableMemorySegments.Count > 0 && _unavailableSubpartitionsCount == 0;
    }

    /// <returns>the future to complete without the lock, because the pool has become available</returns>
    private TaskCompletionSource? CheckAndUpdateAvailability()
    {
        Debug.Assert(Monitor.IsEntered(_availableMemorySegments));

        // There aren't available segments, and we continue to request new memory segment from global pool.
        bool needsSegment = _availableMemorySegments.Count == 0 && !IsRequestedSizeReached();
        bool isGlobalPoolEmpty = needsSegment && !RequestMemorySegmentFromGlobal();

        TaskCompletionSource? toNotify = null;
        if (ShouldBeAvailable())
        {
            toNotify = _availabilityHelper.GetUnavailableToResetAvailable();
        }
        else
        {
            _availabilityHelper.ResetUnavailable();
        }

        // If we can not get a buffer from global pool, we should request from it when it becomes available.
        // It should be noted that if we are already in this status, do not need to repeat the request.
        if (isGlobalPoolEmpty && !_requestingNotificationOfGlobalPoolAvailable)
        {
            RequestMemorySegmentFromGlobalWhenAvailable();
        }

        CheckConsistentAvailability();
        return toNotify;
    }

    private void CheckConsistentAvailability()
    {
        bool shouldBeAvailable = ShouldBeAvailable();
        if (_availabilityHelper.IsApproximatelyAvailable() != shouldBeAvailable)
        {
            throw new InvalidOperationException(
                "Inconsistent availability: expected " + (shouldBeAvailable ? "true" : "false"));
        }
    }

    // ------------------------------------------------------------------------
    // Recycling
    // ------------------------------------------------------------------------

    public void Recycle(MemorySegment memorySegment) => Recycle(memorySegment, UnknownChannel);

    private void Recycle(MemorySegment segment, int channel)
    {
        TaskCompletionSource? toNotify = null;
        while (true)
        {
            IBufferListener? listener;
            using (Synchronized.On(_availableMemorySegments))
            {
                if (channel != UnknownChannel)
                {
                    if (_subpartitionBuffersCount[channel]-- == _maxBuffersPerChannel)
                    {
                        _unavailableSubpartitionsCount--;
                    }
                    // PORT NOTE: Java counts the segment again if a listener does not accept it.
                    channel = UnknownChannel;
                }

                if (_isDestroyed || HasExcessBuffers())
                {
                    ReturnMemorySegment(segment);
                    return;
                }

                if (!_registeredListeners.TryDequeue(out listener))
                {
                    _availableMemorySegments.Enqueue(segment);
                    if (!_availabilityHelper.IsApproximatelyAvailable() && ShouldBeAvailable())
                    {
                        toNotify = _availabilityHelper.GetUnavailableToResetAvailable();
                    }
                    break;
                }

                CheckConsistentAvailability();
            }

            // We do not know which locks have been acquired before the Recycle() or are needed in the
            // notification and which other threads also access them.
            // -> call NotifyBufferAvailable() outside the synchronized block to avoid a deadlock (FLINK-9676)
            if (listener.NotifyBufferAvailable(new NetworkBuffer(segment, this)))
            {
                return;
            }
        }
        FutureUtils.Complete(toNotify);
    }

    /// <summary>Destroy is called after the produce or consume phase of a task finishes.</summary>
    public void LazyDestroy()
    {
        // NOTE: if you change this logic, be sure to update Recycle() as well!
        TaskCompletionSource? toNotify = null;
        using (Synchronized.On(_availableMemorySegments))
        {
            if (!_isDestroyed)
            {
                while (_availableMemorySegments.TryDequeue(out MemorySegment? segment))
                {
                    ReturnMemorySegment(segment);
                }

                while (_registeredListeners.TryDequeue(out IBufferListener? listener))
                {
                    listener.NotifyBufferDestroyed();
                }

                toNotify = _availabilityHelper.GetUnavailableToResetAvailable();

                _isDestroyed = true;
            }
        }

        FutureUtils.Complete(toNotify);

        _networkBufferPool.DestroyBufferPool(this);
    }

    public bool AddBufferListener(IBufferListener listener)
    {
        using (Synchronized.On(_availableMemorySegments))
        {
            if (_availableMemorySegments.Count > 0 || _isDestroyed)
            {
                return false;
            }

            _registeredListeners.Enqueue(listener);
            return true;
        }
    }

    public void SetNumBuffers(int numBuffers)
    {
        TaskCompletionSource? toNotify;
        using (Synchronized.On(_availableMemorySegments))
        {
            if (numBuffers < NumberOfRequiredMemorySegments)
            {
                throw new ArgumentException(
                    string.Create(
                        CultureInfo.InvariantCulture,
                        $"Buffer pool needs at least {NumberOfRequiredMemorySegments} buffers, "
                            + $"but tried to set to {numBuffers}"));
            }

            _currentPoolSize = Math.Min(numBuffers, MaxNumberOfMemorySegments);

            ReturnExcessMemorySegments();

            if (_isDestroyed)
            {
                // FLINK-19964: when two local buffer pools are released concurrently, one of them gets
                // buffers assigned
                // make sure that CheckAndUpdateAvailability is not called as it would proactively acquire one
                // buffer from NetworkBufferPool.
                return;
            }

            toNotify = CheckAndUpdateAvailability();
        }

        FutureUtils.Complete(toNotify);
    }

    private void ReturnMemorySegment(MemorySegment segment)
    {
        Debug.Assert(Monitor.IsEntered(_availableMemorySegments));

        _numberOfRequestedMemorySegments--;
        _networkBufferPool.RecyclePooledMemorySegment(segment);
    }

    private void ReturnExcessMemorySegments()
    {
        while (HasExcessBuffers() && _availableMemorySegments.TryDequeue(out MemorySegment? segment))
        {
            ReturnMemorySegment(segment);
        }
    }

    private bool HasExcessBuffers() => _numberOfRequestedMemorySegments > _currentPoolSize;

    private bool IsRequestedSizeReached() => _numberOfRequestedMemorySegments >= _currentPoolSize;

    public override string ToString()
    {
        using (Synchronized.On(_availableMemorySegments))
        {
            return string.Create(
                CultureInfo.InvariantCulture,
                $"[size: {_currentPoolSize}, required: {NumberOfRequiredMemorySegments}, "
                    + $"requested: {_numberOfRequestedMemorySegments}, "
                    + $"available: {_availableMemorySegments.Count}, max: {MaxNumberOfMemorySegments}, "
                    + $"listeners: {_registeredListeners.Count},"
                    + $"subpartitions: {_subpartitionBuffersCount.Length}, "
                    + $"maxBuffersPerChannel: {_maxBuffersPerChannel}, "
                    + $"destroyed: {(_isDestroyed ? "true" : "false")}]");
        }
    }

    private sealed class SubpartitionBufferRecycler(int channel, LocalBufferPool bufferPool) : IBufferRecycler
    {
        public void Recycle(MemorySegment memorySegment) => bufferPool.Recycle(memorySegment, channel);
    }
}
