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
using FlinkNet.Api.Common.Time;
using FlinkNet.Configuration;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Concurrent;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>
/// The NetworkBufferPool is a fixed size pool of <see cref="MemorySegment"/> instances for the network stack.
///
/// <para>The NetworkBufferPool creates <see cref="LocalBufferPool"/>s from which the individual tasks draw
/// the buffers for the network data transfer. When new local buffer pools are created, the NetworkBufferPool
/// dynamically redistributes the buffers between the pools.</para>
///
/// <para>PORT NOTE: Java uses off-heap memory, which the garbage collector does not move. The port uses
/// arrays that it does not move either (pinned). In .NET, off-heap memory would have to be freed explicitly,
/// so a buffer that is still in use after it has been recycled could destroy the data of others.</para>
/// </summary>
public class NetworkBufferPool : IBufferPoolFactory, IMemorySegmentProvider, IAvailabilityProvider
{
    public const int UnboundedPoolSize = int.MaxValue;

    private const int UsageWarningThreshold = 100;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(NetworkBufferPool));

    private readonly int _totalNumberOfMemorySegments;
    private readonly int _memorySegmentSize;

    /// <summary>The segments that nobody uses. The queue is also the lock for them.</summary>
    private readonly Queue<MemorySegment> _availableMemorySegments;

    private volatile bool _isDestroyed;

    // ---- Managed buffer pools ----------------------------------------------

    private readonly object _factoryLock = new();

    private readonly HashSet<LocalBufferPool> _allBufferPools = [];

    private readonly HashSet<LocalBufferPool> _resizableBufferPools = [];

    private int _numTotalRequiredBuffers;

    private readonly TimeSpan _requestSegmentsTimeout;

    private readonly AvailabilityHelper _availabilityHelper = new();

    private int _lastCheckedUsage = -1;

    /// <summary>Allocates all <see cref="MemorySegment"/> instances managed by this pool.</summary>
    /// <param name="numberOfSegmentsToAllocate">The number of segments</param>
    /// <param name="segmentSize">The size of a segment in bytes</param>
    /// <param name="requestSegmentsTimeout">How long a request for exclusive segments waits until it fails.
    /// Without a value, it waits as long as it takes.</param>
    public NetworkBufferPool(
        int numberOfSegmentsToAllocate, int segmentSize, TimeSpan? requestSegmentsTimeout = null)
    {
        _totalNumberOfMemorySegments = numberOfSegmentsToAllocate;
        _memorySegmentSize = segmentSize;
        _requestSegmentsTimeout = requestSegmentsTimeout ?? TimeSpan.FromMilliseconds(int.MaxValue);
        if (_requestSegmentsTimeout < TimeSpan.FromMilliseconds(1))
        {
            throw new ArgumentException("The timeout for requesting exclusive buffers should be positive.");
        }

        _availableMemorySegments = Allocate(numberOfSegmentsToAllocate, segmentSize);
        _availabilityHelper.ResetAvailable();

        Log.LogInformation(
            "Allocated {Size} MB for network buffer pool (number of memory segments: {NumberOfSegments}, "
                + "bytes per segment: {SegmentSize}).",
            ((long)segmentSize * _availableMemorySegments.Count) >> 20,
            _availableMemorySegments.Count,
            segmentSize);
    }

    public bool IsDestroyed => _isDestroyed;

    public int TotalNumberOfMemorySegments => _isDestroyed ? 0 : _totalNumberOfMemorySegments;

    public long TotalMemory => (long)TotalNumberOfMemorySegments * _memorySegmentSize;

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

    public long AvailableMemory => (long)NumberOfAvailableMemorySegments * _memorySegmentSize;

    public int NumberOfUsedMemorySegments => TotalNumberOfMemorySegments - NumberOfAvailableMemorySegments;

    public long UsedMemory => (long)NumberOfUsedMemorySegments * _memorySegmentSize;

    public int NumberOfRegisteredBufferPools
    {
        get
        {
            using (Synchronized.On(_factoryLock))
            {
                return _allBufferPools.Count;
            }
        }
    }

    public long EstimatedNumberOfRequestedMemorySegments
    {
        get
        {
            using (Synchronized.On(_factoryLock))
            {
                return _allBufferPools.Sum(pool => (long)pool.EstimatedNumberOfRequestedMemorySegments);
            }
        }
    }

    public long EstimatedRequestedMemory => EstimatedNumberOfRequestedMemorySegments * _memorySegmentSize;

    /// <summary>How much of the memory has been requested, in percent.</summary>
    public int EstimatedRequestedSegmentsUsage
    {
        get
        {
            int total = TotalNumberOfMemorySegments;
            return total == 0 ? 0 : checked((int)(100L * EstimatedNumberOfRequestedMemorySegments / total));
        }
    }

    /// <summary>
    /// Different from <see cref="RequestUnpooledMemorySegments"/> for unpooled segments allocation. This
    /// method and the below <see cref="RequestPooledMemorySegmentsBlocking"/> method are designed to be used
    /// from <see cref="LocalBufferPool"/> for pooled memory segments allocation. Note that these methods for
    /// pooled memory segments requesting and recycling are prohibited from acquiring the factoryLock to avoid
    /// deadlock.
    /// </summary>
    /// <returns>null if no segment is available</returns>
    public virtual MemorySegment? RequestPooledMemorySegment()
    {
        using (Synchronized.On(_availableMemorySegments))
        {
            return InternalRequestMemorySegment();
        }
    }

    /// <inheritdoc cref="RequestUnpooledMemorySegments" path="/exception"/>
    public IReadOnlyCollection<MemorySegment> RequestPooledMemorySegmentsBlocking(
        int numberOfSegmentsToRequest) => InternalRequestMemorySegments(numberOfSegmentsToRequest);

    /// <summary>
    /// Corresponding to <see cref="RequestPooledMemorySegmentsBlocking"/> and
    /// <see cref="RequestPooledMemorySegment"/>, this method is for pooled memory segments recycling.
    /// </summary>
    public void RecyclePooledMemorySegment(MemorySegment segment)
    {
        ArgumentNullException.ThrowIfNull(segment);
        InternalRecycleMemorySegments([segment]);
    }

    /// <summary>
    /// Unpooled memory segments are requested directly from <see cref="NetworkBufferPool"/>, as opposed to
    /// pooled segments, that are requested through <see cref="IBufferPool"/> that was created from this
    /// <see cref="NetworkBufferPool"/> (see <see cref="CreateBufferPool(int, int)"/>). They are used for
    /// example for exclusive <c>RemoteInputChannel</c> credits, that are permanently assigned to that
    /// channel, and never returned to any <see cref="IBufferPool"/>. As opposed to pooled segments, when
    /// requested, unpooled segments needs to be accounted against the total of required buffers, which might
    /// require redistribution of the segments.
    /// </summary>
    /// <exception cref="IOException">if there are not enough segments, or if they do not become available in
    /// time</exception>
    /// <exception cref="ThreadInterruptedException">if the thread is interrupted while it waits. PORT NOTE:
    /// Java wraps it in an <c>IOException</c>.</exception>
    public IReadOnlyCollection<MemorySegment> RequestUnpooledMemorySegments(int numberOfSegmentsToRequest)
    {
        if (numberOfSegmentsToRequest < 0)
        {
            throw new ArgumentException("Number of buffers to request must be non-negative.");
        }

        using (Synchronized.On(_factoryLock))
        {
            CheckNotDestroyed();

            if (numberOfSegmentsToRequest == 0)
            {
                return [];
            }

            TryRedistributeBuffers(numberOfSegmentsToRequest);
        }

        try
        {
            return InternalRequestMemorySegments(numberOfSegmentsToRequest);
        }
        catch
        {
            RevertRequiredBuffers(numberOfSegmentsToRequest);
            throw;
        }
    }

    /// <summary>Corresponding to <see cref="RequestUnpooledMemorySegments"/>, this method is for unpooled
    /// memory segments recycling.</summary>
    public void RecycleUnpooledMemorySegments(IReadOnlyCollection<MemorySegment> segments)
    {
        InternalRecycleMemorySegments(segments);
        RevertRequiredBuffers(segments.Count);
    }

    public void Destroy()
    {
        using (Synchronized.On(_factoryLock))
        {
            _isDestroyed = true;
        }

        using (Synchronized.On(_availableMemorySegments))
        {
            while (_availableMemorySegments.TryDequeue(out MemorySegment? segment))
            {
                segment.Free();
            }
        }
    }

    public void MaybeLogUsageWarning()
    {
        if (GetUsageWarning() is { } usageWarning)
        {
            Log.LogWarning("{Message}", usageWarning);
        }
    }

    internal string? GetUsageWarning()
    {
        int currentUsage = EstimatedRequestedSegmentsUsage;
        string? message = null;
        // do not log warning if the value hasn't changed to avoid spamming warnings.
        if (currentUsage >= UsageWarningThreshold && _lastCheckedUsage != currentUsage)
        {
            long totalMemory = TotalMemory;
            long requestedMemory = EstimatedRequestedMemory;
            message = string.Create(
                CultureInfo.InvariantCulture,
                $"Memory usage [{currentUsage}%] is too high to satisfy all of the requests. "
                    + $"This can severely impact network throughput. "
                    + $"Please consider increasing available network memory, "
                    + $"or decreasing configured size of network buffer pools. "
                    + $"(totalMemory={Format(totalMemory)}, requestedMemory={Format(requestedMemory)}, "
                    + $"missingMemory={Format(requestedMemory - totalMemory)})");
        }
        else if (currentUsage < UsageWarningThreshold && _lastCheckedUsage >= UsageWarningThreshold)
        {
            message = string.Create(
                CultureInfo.InvariantCulture, $"Memory usage [{currentUsage}%] went back to normal");
        }

        _lastCheckedUsage = currentUsage;
        return message;

        static string Format(long bytes) => new MemorySize(bytes).ToHumanReadableString();
    }

    public int CountBuffers()
    {
        using (Synchronized.On(_factoryLock))
        {
            return _allBufferPools.Sum(pool => pool.NumBuffers);
        }
    }

    /// <summary>Returns a future that is completed when there are free segments in this pool.</summary>
    public Task GetAvailableFuture() => _availabilityHelper.GetAvailableFuture();

    /// <inheritdoc cref="IAvailabilityProvider.IsAvailable"/>
    public bool IsAvailable() => _availabilityHelper.IsAvailable();

    // ------------------------------------------------------------------------
    // BufferPoolFactory
    // ------------------------------------------------------------------------

    public IBufferPool CreateBufferPool(int numRequiredBuffers, int maxUsedBuffers) =>
        CreateBufferPool(numRequiredBuffers, maxUsedBuffers, 0, int.MaxValue, 0);

    public IBufferPool CreateBufferPool(
        int numRequiredBuffers,
        int maxUsedBuffers,
        int numSubpartitions,
        int maxBuffersPerChannel,
        int maxOverdraftBuffersPerGate)
    {
        // It is necessary to use a separate lock from the one used for buffer requests to ensure deadlock
        // freedom for failure cases.
        using (Synchronized.On(_factoryLock))
        {
            CheckNotDestroyed();

            // Ensure that the number of required buffers can be satisfied. With dynamic memory management
            // this should become obsolete.
            CheckRequiredBuffers(numRequiredBuffers);

            // We are good to go, create a new buffer pool and redistribute non-fixed size buffers.
            var localBufferPool = new LocalBufferPool(
                this,
                numRequiredBuffers,
                maxUsedBuffers,
                numSubpartitions,
                maxBuffersPerChannel,
                maxOverdraftBuffersPerGate);

            // PORT NOTE: Java already counts these buffers before it creates the pool. They stay lost if this
            // fails because of an invalid argument.
            _numTotalRequiredBuffers += numRequiredBuffers;
            _allBufferPools.Add(localBufferPool);

            if (numRequiredBuffers < maxUsedBuffers)
            {
                _resizableBufferPools.Add(localBufferPool);
            }

            RedistributeBuffers();

            return localBufferPool;
        }
    }

    public void DestroyBufferPool(IBufferPool bufferPool)
    {
        if (bufferPool is not LocalBufferPool localBufferPool)
        {
            throw new ArgumentException("bufferPool is no LocalBufferPool");
        }

        using (Synchronized.On(_factoryLock))
        {
            if (_allBufferPools.Remove(localBufferPool))
            {
                _numTotalRequiredBuffers -= localBufferPool.NumberOfRequiredMemorySegments;
                _resizableBufferPools.Remove(localBufferPool);

                RedistributeBuffers();
            }
        }
    }

    /// <summary>Destroys all buffer pools that allocate their buffers from this buffer pool (created via
    /// <see cref="CreateBufferPool(int, int)"/>).</summary>
    public void DestroyAllBufferPools()
    {
        using (Synchronized.On(_factoryLock))
        {
            // create a copy, since the pools remove themselves
            foreach (LocalBufferPool pool in _allBufferPools.ToArray())
            {
                pool.LazyDestroy();
            }

            // some sanity checks
            if (_allBufferPools.Count > 0 || _numTotalRequiredBuffers > 0 || _resizableBufferPools.Count > 0)
            {
                throw new InvalidOperationException(
                    "NetworkBufferPool is not empty after destroying all LocalBufferPools");
            }
        }
    }

    private static Queue<MemorySegment> Allocate(int numberOfSegments, int segmentSize)
    {
        var segments = new Queue<MemorySegment>();
        try
        {
            segments.EnsureCapacity(numberOfSegments);
            for (int i = 0; i < numberOfSegments; i++)
            {
                byte[] memory = GC.AllocateArray<byte>(segmentSize, pinned: true);
                segments.Enqueue(MemorySegmentFactory.Wrap(memory));
            }
            return segments;
        }
        catch (OutOfMemoryException e)
        {
            long requiredMb = ((long)segmentSize * numberOfSegments) >> 20;
            long allocatedMb = ((long)segmentSize * segments.Count) >> 20;
            throw new OutOfMemoryException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Could not allocate enough memory segments for NetworkBufferPool "
                        + $"(required (MB): {requiredMb}, allocated (MB): {allocatedMb}, "
                        + $"missing (MB): {requiredMb - allocatedMb}). Cause: {e.Message}"),
                e);
        }
    }

    private List<MemorySegment> InternalRequestMemorySegments(int numberOfSegmentsToRequest)
    {
        var segments = new List<MemorySegment>(numberOfSegmentsToRequest);
        try
        {
            Deadline deadline = Deadline.FromNow(_requestSegmentsTimeout);
            while (true)
            {
                if (_isDestroyed)
                {
                    throw new InvalidOperationException("Buffer pool is destroyed.");
                }

                MemorySegment? segment;
                using (Synchronized.On(_availableMemorySegments))
                {
                    segment = InternalRequestMemorySegment();
                    if (segment is null)
                    {
                        Monitor.Wait(_availableMemorySegments, 2000);
                    }
                }
                if (segment is not null)
                {
                    segments.Add(segment);
                }

                if (segments.Count >= numberOfSegmentsToRequest)
                {
                    return segments;
                }

                if (!deadline.HasTimeLeft)
                {
                    throw new IOException(
                        string.Create(
                            CultureInfo.InvariantCulture,
                            $"Timeout triggered when requesting exclusive buffers: {GetConfigDescription()}, "
                                + $" or you may increase the timeout which is "
                                + $"{(long)_requestSegmentsTimeout.TotalMilliseconds}ms by setting the key "
                                + $"'{NettyShuffleEnvironmentOptions.NetworkBuffersRequestTimeout.Key}'."));
                }
            }
        }
        catch
        {
            InternalRecycleMemorySegments(segments);
            throw;
        }
    }

    private MemorySegment? InternalRequestMemorySegment()
    {
        Debug.Assert(Monitor.IsEntered(_availableMemorySegments));

        if (_availableMemorySegments.TryDequeue(out MemorySegment? segment)
            && _availableMemorySegments.Count == 0)
        {
            _availabilityHelper.ResetUnavailable();
        }
        return segment;
    }

    private void InternalRecycleMemorySegments(IReadOnlyCollection<MemorySegment> segments)
    {
        TaskCompletionSource? toNotify = null;
        using (Synchronized.On(_availableMemorySegments))
        {
            if (_availableMemorySegments.Count == 0 && segments.Count > 0)
            {
                toNotify = _availabilityHelper.GetUnavailableToResetAvailable();
            }
            foreach (MemorySegment segment in segments)
            {
                _availableMemorySegments.Enqueue(segment);
            }
            Monitor.PulseAll(_availableMemorySegments);
        }

        FutureUtils.Complete(toNotify);
    }

    private void RevertRequiredBuffers(int size)
    {
        using (Synchronized.On(_factoryLock))
        {
            _numTotalRequiredBuffers -= size;

            // note: if this fails, we're fine for the buffer pool since we already recycled the segments
            RedistributeBuffers();
        }
    }

    private void CheckNotDestroyed()
    {
        if (_isDestroyed)
        {
            throw new InvalidOperationException("Network buffer pool has already been destroyed.");
        }
    }

    private void CheckRequiredBuffers(int numRequiredBuffers)
    {
        int numAvailable = _totalNumberOfMemorySegments - _numTotalRequiredBuffers;
        if (numRequiredBuffers > numAvailable)
        {
            throw new IOException(
                string.Create(
                    CultureInfo.InvariantCulture,
                    $"Insufficient number of network buffers: required {numRequiredBuffers}, "
                        + $"but only {numAvailable} available. {GetConfigDescription()}."));
        }
    }

    private void TryRedistributeBuffers(int numberOfSegmentsToRequest)
    {
        Debug.Assert(Monitor.IsEntered(_factoryLock));

        CheckRequiredBuffers(numberOfSegmentsToRequest);

        _numTotalRequiredBuffers += numberOfSegmentsToRequest;

        try
        {
            RedistributeBuffers();
        }
        catch
        {
            _numTotalRequiredBuffers -= numberOfSegmentsToRequest;

            RedistributeBuffers();
            throw;
        }
    }

    private void RedistributeBuffers()
    {
        Debug.Assert(Monitor.IsEntered(_factoryLock));

        if (_resizableBufferPools.Count == 0)
        {
            return;
        }

        // All buffers, which are not among the required ones
        int numAvailableMemorySegment = _totalNumberOfMemorySegments - _numTotalRequiredBuffers;

        if (numAvailableMemorySegment == 0)
        {
            // in this case, we need to redistribute buffers so that every pool gets its minimum
            foreach (LocalBufferPool bufferPool in _resizableBufferPools)
            {
                bufferPool.SetNumBuffers(bufferPool.NumberOfRequiredMemorySegments);
            }
            return;
        }

        // With buffer pools being potentially limited, let's distribute the available memory segments based
        // on the capacity of each buffer pool, i.e. the maximum number of segments an unlimited buffer pool
        // can take is numAvailableMemorySegment, for limited buffer pools it may be less. Based on this and
        // the sum of all these values (totalCapacity), we build a ratio that we use to distribute the
        // buffers.
        long totalCapacity = 0; // long to avoid int overflow

        foreach (LocalBufferPool bufferPool in _resizableBufferPools)
        {
            totalCapacity += Math.Min(numAvailableMemorySegment, GetExcessMax(bufferPool));
        }

        // no capacity to receive additional buffers?
        if (totalCapacity == 0)
        {
            return; // necessary to avoid div by zero when nothing to re-distribute
        }

        // since one of the arguments of 'min(a,b)' is a positive int, this is actually guaranteed to be
        // within the 'int' domain (we use a checked downCast to handle possible bugs more gracefully).
        int memorySegmentsToDistribute = checked((int)Math.Min(numAvailableMemorySegment, totalCapacity));

        long totalPartsUsed = 0; // of totalCapacity
        int numDistributedMemorySegment = 0;
        foreach (LocalBufferPool bufferPool in _resizableBufferPools)
        {
            int excessMax = GetExcessMax(bufferPool);

            // shortcut
            if (excessMax == 0)
            {
                continue;
            }

            totalPartsUsed += Math.Min(numAvailableMemorySegment, excessMax);

            // avoid remaining buffers by looking at the total capacity that should have been re-distributed
            // up until here. The downcast will always succeed, because both arguments of the subtraction are
            // in the 'int' domain
            int mySize = checked(
                (int)(memorySegmentsToDistribute * totalPartsUsed / totalCapacity
                    - numDistributedMemorySegment));

            numDistributedMemorySegment += mySize;
            bufferPool.SetNumBuffers(bufferPool.NumberOfRequiredMemorySegments + mySize);
        }

        Debug.Assert(totalPartsUsed == totalCapacity);
        Debug.Assert(numDistributedMemorySegment == memorySegmentsToDistribute);

        static int GetExcessMax(LocalBufferPool bufferPool) =>
            bufferPool.MaxNumberOfMemorySegments - bufferPool.NumberOfRequiredMemorySegments;
    }

    private string GetConfigDescription() =>
        string.Create(
            CultureInfo.InvariantCulture,
            $"The total number of network buffers is currently set to {_totalNumberOfMemorySegments} of "
                + $"{_memorySegmentSize} bytes each. "
                + $"You can increase this number by setting the configuration keys "
                + $"'{TaskManagerOptions.NetworkMemoryFraction.Key}', "
                + $"'{TaskManagerOptions.NetworkMemoryMin.Key}', and "
                + $"'{TaskManagerOptions.NetworkMemoryMax.Key}'");
}
