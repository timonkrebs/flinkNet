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
using FlinkNet.Runtime.Shuffle;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>Tests for <see cref="ResultPartitionManager"/>.</summary>
public class ResultPartitionManagerTest
{
    private readonly ResultPartitionManager _partitionManager = new();
    private readonly ResultPartition _partition = PartitionTestUtils.CreatePartition();

    /// <summary>Tests that <see cref="ResultPartitionManager.CreateSubpartitionView"/> would throw
    /// <see cref="PartitionNotFoundException"/> if this partition was not registered before.</summary>
    [Fact]
    public void TestThrowPartitionNotFoundException() =>
        PartitionTestUtils.VerifyCreateSubpartitionViewThrowsException(
            _partitionManager, _partition.PartitionId);

    /// <summary>Tests <see cref="ResultPartitionManager.CreateSubpartitionView"/> successful if this
    /// partition was already registered before.</summary>
    [Fact]
    public void TestCreateViewForRegisteredPartition()
    {
        _partitionManager.RegisterResultPartition(_partition);

        Assert.NotNull(
            _partitionManager.CreateSubpartitionView(
                _partition.PartitionId,
                new ResultSubpartitionIndexSet(0),
                new NoOpBufferAvailabilityListener()));
    }

    /// <summary>Tests <see cref="ResultPartitionManager.CreateSubpartitionView"/> would throw a
    /// <see cref="PartitionNotFoundException"/> if this partition was already released before.</summary>
    [Fact]
    public void TestCreateViewForReleasedPartition()
    {
        _partitionManager.RegisterResultPartition(_partition);
        Assert.Equal([_partition.PartitionId], _partitionManager.GetUnreleasedPartitions());
        _partitionManager.ReleasePartition(_partition.PartitionId, null);

        Assert.True(_partition.IsReleased);
        Assert.Empty(_partitionManager.GetUnreleasedPartitions());
        PartitionTestUtils.VerifyCreateSubpartitionViewThrowsException(
            _partitionManager, _partition.PartitionId);
    }

    [Fact]
    public void TestGetMetricsOfPartition()
    {
        Assert.Null(_partitionManager.GetMetricsOfPartition(_partition.PartitionId));

        _partition.ResultPartitionBytes.IncAll(100);
        _partitionManager.RegisterResultPartition(_partition);

        IShuffleMetrics? metrics = _partitionManager.GetMetricsOfPartition(_partition.PartitionId);
        Assert.Equal([100], metrics?.PartitionBytes.SubpartitionBytes);
    }

    [Fact]
    public void TestRegisterTwice()
    {
        _partitionManager.RegisterResultPartition(_partition);

        Assert.Throws<InvalidOperationException>(() => _partitionManager.RegisterResultPartition(_partition));
    }

    [Fact]
    public void TestShutdown()
    {
        _partitionManager.RegisterResultPartition(_partition);
        _partitionManager.Shutdown();

        Assert.True(_partition.IsReleased);
        Assert.Empty(_partitionManager.GetUnreleasedPartitions());
        PartitionTestUtils.VerifyCreateSubpartitionViewThrowsException(
            _partitionManager, _partition.PartitionId);
        Assert.Throws<InvalidOperationException>(
            () => _partitionManager.RegisterResultPartition(PartitionTestUtils.CreatePartition()));
    }
}
