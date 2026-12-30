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

using FlinkNet.Runtime.Io.Network.Partition;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Not in Java: tests for the properties of the <see cref="ResultPartitionType"/>s. The expected
/// values come from Java's class.</summary>
public class ResultPartitionTypeTest
{
    [Theory]
    [InlineData(
        ResultPartitionType.Blocking, "blocking, compressible, reconsumable, released by scheduler")]
    [InlineData(
        ResultPartitionType.BlockingPersistent,
        "blocking, compressible, persistent, reconsumable, released by scheduler")]
    [InlineData(
        ResultPartitionType.Pipelined,
        "can be pipelined, must be pipelined, pipelined, released by upstream")]
    [InlineData(
        ResultPartitionType.PipelinedBounded,
        "bounded, can be pipelined, must be pipelined, pipelined, released by upstream")]
    [InlineData(
        ResultPartitionType.PipelinedApproximate, "bounded, can be pipelined, released by upstream")]
    [InlineData(
        ResultPartitionType.HybridFull,
        "can be pipelined, compressible, hybrid, reconsumable, released by scheduler")]
    [InlineData(
        ResultPartitionType.HybridSelective, "can be pipelined, compressible, hybrid, released by scheduler")]
    public void TestProperties(ResultPartitionType type, string expected)
    {
        (string Name, bool HasProperty)[] properties =
        [
            ("blocking", type.IsBlockingOrBlockingPersistentResultPartition()),
            ("bounded", type.IsBounded()),
            ("can be pipelined", type.CanBePipelinedConsumed()),
            ("compressible", type.SupportCompression()),
            ("hybrid", type.IsHybridResultPartition()),
            ("must be pipelined", type.MustBePipelinedConsumed()),
            ("persistent", type.IsPersistent()),
            ("pipelined", type.IsPipelinedOrPipelinedBoundedResultPartition()),
            ("reconsumable", type.IsReconsumable()),
            ("released by scheduler", type.IsReleaseByScheduler()),
            ("released by upstream", type.IsReleaseByUpstream()),
        ];

        Assert.Equal(
            expected,
            string.Join(
                ", ", properties.Where(property => property.HasProperty).Select(property => property.Name)));
    }
}
