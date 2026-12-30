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

/// <summary>A factory for buffer pools.</summary>
public interface IBufferPoolFactory
{
    /// <summary>
    /// Tries to create a buffer pool, which is guaranteed to provide at least the number of required buffers.
    ///
    /// <para>The buffer pool is of dynamic size with at least <paramref name="numRequiredBuffers"/>
    /// buffers.</para>
    /// </summary>
    /// <param name="numRequiredBuffers">minimum number of network buffers in this pool</param>
    /// <param name="maxUsedBuffers">maximum number of network buffers this pool offers</param>
    /// <exception cref="IOException">if there are not enough buffers</exception>
    IBufferPool CreateBufferPool(int numRequiredBuffers, int maxUsedBuffers);

    /// <summary>
    /// Tries to create a buffer pool with an owner, which is guaranteed to provide at least the number of
    /// required buffers.
    ///
    /// <para>The buffer pool is of dynamic size with at least <paramref name="numRequiredBuffers"/>
    /// buffers.</para>
    /// </summary>
    /// <param name="numRequiredBuffers">minimum number of network buffers in this pool</param>
    /// <param name="maxUsedBuffers">maximum number of network buffers this pool offers</param>
    /// <param name="numSubpartitions">number of subpartitions in this pool</param>
    /// <param name="maxBuffersPerChannel">maximum number of buffers to use for each channel</param>
    /// <param name="maxOverdraftBuffersPerGate">maximum number of overdraft buffers to use for each
    /// gate</param>
    /// <exception cref="IOException">if there are not enough buffers</exception>
    IBufferPool CreateBufferPool(
        int numRequiredBuffers,
        int maxUsedBuffers,
        int numSubpartitions,
        int maxBuffersPerChannel,
        int maxOverdraftBuffersPerGate);

    /// <summary>Destroy callback for updating factory book keeping.</summary>
    void DestroyBufferPool(IBufferPool bufferPool);
}
