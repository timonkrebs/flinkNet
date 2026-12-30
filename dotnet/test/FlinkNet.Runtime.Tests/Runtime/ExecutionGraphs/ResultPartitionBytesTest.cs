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

using FlinkNet.Runtime.ExecutionGraphs;
using Xunit;

namespace FlinkNet.Tests.Runtime.ExecutionGraphs;

/// <summary>Not in Java: tests for the <see cref="ResultPartitionBytes"/>.</summary>
public class ResultPartitionBytesTest
{
    [Fact]
    public void TestMergeAll()
    {
        ResultPartitionBytes[] partitions = [new([1, 20]), new([2, 30]), new([3, long.MaxValue / 2])];

        long[] merged = ResultPartitionBytes.MergeAll(partitions).SubpartitionBytes;

        Assert.Equal(new[] { 6, (long.MaxValue / 2) + 50 }, merged);
        Assert.Equal(new[] { 1L, 20L }, partitions[0].SubpartitionBytes);
    }

    [Fact]
    public void TestMergeInvalidPartitions()
    {
        Assert.Throws<ArgumentException>(() => ResultPartitionBytes.MergeAll([]));
        Assert.Throws<ArgumentException>(() => ResultPartitionBytes.MergeAll([new([1]), new([1, 2])]));
    }
}
