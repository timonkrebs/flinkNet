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

namespace FlinkNet.Runtime.Shuffle;

/// <summary>
/// Utils to calculate network memory requirement of a vertex from network configuration and details of input
/// and output.
///
/// <para>PORT NOTE: this only has what partitions of streaming jobs need so far. The size of the pools of
/// sorted and tiered partitions follows with batch jobs, and the announcement of the required memory with the
/// resource management.</para>
/// </summary>
public static class NettyShuffleUtils
{
    /// <summary>Calculates and returns local network buffer pool size used by the result partition. The two
    /// values represent the min/max buffers require by the pool.</summary>
    public static (int Min, int Max) GetMinMaxNetworkBuffersPerResultPartition(
        int configuredNetworkBuffersPerChannel,
        int numFloatingBuffersPerGate,
        int numSubpartitions,
        ResultPartitionType type)
    {
        int min = numSubpartitions + 1;
        int max = type.IsBounded()
            ? numSubpartitions * configuredNetworkBuffersPerChannel + numFloatingBuffersPerGate
            : NetworkBufferPool.UnboundedPoolSize;

        // for each upstream hash-based blocking/pipelined subpartition, at least one buffer is
        // needed even the configured network buffers per channel is 0 and this behavior is for
        // performance. If it's not guaranteed that each subpartition can get at least one buffer,
        // more partial buffers with little data will be outputted to network/disk and recycled to
        // be used by other subpartitions which can not get a buffer for data caching.
        return (min, Math.Max(min, max));
    }
}
