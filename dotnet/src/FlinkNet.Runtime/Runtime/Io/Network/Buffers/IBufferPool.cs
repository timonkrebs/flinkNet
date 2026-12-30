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

namespace FlinkNet.Runtime.Io.Network.Buffers;

/// <summary>A dynamically sized buffer pool.</summary>
public interface IBufferPool : IBufferProvider, IBufferRecycler
{
    /// <summary>Reserves the target number of segments to this pool. Will throw an exception if it can not
    /// allocate enough segments.</summary>
    void ReserveSegments(int numberOfSegmentsToReserve);

    /// <summary>
    /// Destroys this buffer pool.
    ///
    /// <para>If not all buffers are available, they are recycled lazily as soon as they are recycled.</para>
    /// </summary>
    void LazyDestroy();

    /// <summary>Returns the number of guaranteed (minimum number of) memory segments of this buffer
    /// pool.</summary>
    int NumberOfRequiredMemorySegments { get; }

    /// <summary>Returns the maximum number of memory segments this buffer pool should use.</summary>
    /// <returns>maximum number of memory segments to use or <see cref="int.MaxValue"/> if unlimited</returns>
    int MaxNumberOfMemorySegments { get; }

    /// <summary>
    /// Returns the current size of this buffer pool.
    ///
    /// <para>The size of the buffer pool can change dynamically at runtime.</para>
    /// </summary>
    int NumBuffers { get; }

    /// <summary>
    /// Sets the current size of this buffer pool.
    ///
    /// <para>The size needs to be greater or equal to the guaranteed number of memory segments.</para>
    /// </summary>
    void SetNumBuffers(int numBuffers);

    /// <summary>The max overdraft buffer size of per gate.</summary>
    int MaxOverdraftBuffersPerGate { get; set; }

    /// <summary>Returns the number memory segments, which are currently held by this buffer pool.</summary>
    int NumberOfAvailableMemorySegments { get; }

    /// <summary>Returns the number of used buffers of this buffer pool.</summary>
    int BestEffortGetNumOfUsedBuffers();

    /// <summary>Returns the requested buffer count for target channel.</summary>
    int GetBuffersCountUnsafe(int targetChannel) => 0;
}
