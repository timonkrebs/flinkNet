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
using FlinkNet.Runtime.Shuffle;
using Xunit;

namespace FlinkNet.Tests.Runtime.Shuffle;

/// <summary>Test for <see cref="NettyShuffleUtils"/>. Java's test needs the announcement of the required
/// memory.</summary>
public class NettyShuffleUtilsTest
{
    [Theory]
    [InlineData(ResultPartitionType.PipelinedBounded, 5, 8, 3, 4, 23)]
    [InlineData(ResultPartitionType.PipelinedApproximate, 5, 8, 3, 4, 23)]
    [InlineData(ResultPartitionType.Pipelined, 5, 8, 3, 4, NetworkBufferPool.UnboundedPoolSize)]
    // at least one buffer for each subpartition
    [InlineData(ResultPartitionType.PipelinedBounded, 0, 8, 100, 101, 101)]
    public void TestMinMaxNetworkBuffersPerResultPartition(
        ResultPartitionType type,
        int buffersPerChannel,
        int floatingBuffersPerGate,
        int numSubpartitions,
        int expectedMin,
        int expectedMax) =>
        Assert.Equal(
            (expectedMin, expectedMax),
            NettyShuffleUtils.GetMinMaxNetworkBuffersPerResultPartition(
                buffersPerChannel, floatingBuffersPerGate, numSubpartitions, type));
}
