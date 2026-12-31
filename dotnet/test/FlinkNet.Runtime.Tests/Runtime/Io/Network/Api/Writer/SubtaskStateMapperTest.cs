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

using FlinkNet.Runtime.Io.Network.Api.Writer;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io.Network.Api.Writer;

/// <summary>Tests to <see cref="SubtaskStateMapper"/>.</summary>
public class SubtaskStateMapperTest
{
    [Fact]
    public void TestFirstTaskMappingOnScaleDown() =>
        AssertMapping(SubtaskStateMapper.First, 3, 2, [0, 1, 2], []);

    [Fact]
    public void TestFirstTaskMappingOnNoScale() =>
        // this may be a bit surprising, but the optimization should be done on call-site
        AssertMapping(SubtaskStateMapper.First, 3, 3, [0, 1, 2], [], []);

    [Fact]
    public void TestFirstTaskMappingOnScaleUp() =>
        AssertMapping(SubtaskStateMapper.First, 3, 4, [0, 1, 2], [], [], []);

    [Fact]
    public void TestFullTaskMappingOnScaleDown() =>
        AssertMapping(SubtaskStateMapper.Full, 3, 2, [0, 1, 2], [0, 1, 2]);

    [Fact]
    public void TestFullTaskMappingOnNoScale() =>
        // this may be a bit surprising, but the optimization should be done on call-site
        AssertMapping(SubtaskStateMapper.Full, 3, 3, [0, 1, 2], [0, 1, 2], [0, 1, 2]);

    [Fact]
    public void TestFullTaskMappingOnScaleUp() =>
        AssertMapping(SubtaskStateMapper.Full, 3, 4, [0, 1, 2], [0, 1, 2], [0, 1, 2], [0, 1, 2]);

    [Fact]
    public void TestRangeSelectorTaskMappingOnScaleDown()
    {
        // 3 partitions: [0; 43) [43; 87) [87; 128)
        // 2 partitions: [0; 64) [64; 128)
        AssertMapping(SubtaskStateMapper.Range, 3, 2, [0, 1], [1, 2]);
        AssertMapping(SubtaskStateMapper.Range, 10, 2, [0, 1, 2, 3, 4], [5, 6, 7, 8, 9]);
        AssertMapping(SubtaskStateMapper.Range, 10, 1, [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
    }

    [Fact]
    public void TestRangeSelectorTaskMappingOnNoScale() =>
        AssertMapping(SubtaskStateMapper.Range, 3, 3, [0], [1], [2]);

    [Fact]
    public void TestRangeSelectorTaskMappingOnScaleUp()
    {
        AssertMapping(SubtaskStateMapper.Range, 3, 4, [0], [0, 1], [1, 2], [2]);
        AssertMapping(SubtaskStateMapper.Range, 3, 7, [0], [0], [0, 1], [1], [1, 2], [2], [2]);
    }

    [Fact]
    public void TestRoundRobinTaskMappingOnScaleDown()
    {
        AssertMapping(SubtaskStateMapper.RoundRobin, 10, 4, [0, 4, 8], [1, 5, 9], [2, 6], [3, 7]);
        AssertMapping(SubtaskStateMapper.RoundRobin, 5, 4, [0, 4], [1], [2], [3]);
        AssertMapping(SubtaskStateMapper.RoundRobin, 5, 2, [0, 2, 4], [1, 3]);
        AssertMapping(SubtaskStateMapper.RoundRobin, 5, 1, [0, 1, 2, 3, 4]);
    }

    [Fact]
    public void TestRoundRobinTaskMappingOnNoScale()
    {
        AssertMapping(
            SubtaskStateMapper.RoundRobin, 10, 10, [0], [1], [2], [3], [4], [5], [6], [7], [8], [9]);
        AssertMapping(SubtaskStateMapper.RoundRobin, 5, 5, [0], [1], [2], [3], [4]);
        AssertMapping(SubtaskStateMapper.RoundRobin, 1, 1, [0]);
    }

    [Fact]
    public void TestRoundRobinTaskMappingOnScaleUp()
    {
        AssertMapping(SubtaskStateMapper.RoundRobin, 4, 10, [0], [1], [2], [3], [], [], [], [], [], []);
        AssertMapping(SubtaskStateMapper.RoundRobin, 4, 5, [0], [1], [2], [3], []);
        AssertMapping(SubtaskStateMapper.RoundRobin, 2, 5, [0], [1], [], [], []);
        AssertMapping(SubtaskStateMapper.RoundRobin, 1, 5, [0], [], [], [], []);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestArbitraryAndUnsupported()
    {
        AssertMapping(SubtaskStateMapper.Arbitrary, 5, 2, [0, 2, 4], [1, 3]);
        Assert.StartsWith(
            "Cannot rescale the given pointwise partitioner.",
            Assert.Throws<NotSupportedException>(
                () => SubtaskStateMapper.Unsupported.GetOldSubtasks(0, 3, 2)).Message);
        Assert.Equal(
            [SubtaskStateMapper.Full, SubtaskStateMapper.Range],
            Enum.GetValues<SubtaskStateMapper>().Where(mapper => mapper.IsAmbiguous()));
    }

    private static void AssertMapping(
        SubtaskStateMapper mapper, int oldParallelism, int newParallelism, params int[][] expected) =>
        Assert.Equal(
            expected,
            Enumerable.Range(0, newParallelism)
                .Select(newSubtask => mapper.GetOldSubtasks(newSubtask, oldParallelism, newParallelism)));
}
