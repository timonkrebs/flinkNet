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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Api.Connector.Source.Lib;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source;

using NumberSequenceSplit = NumberSequenceSource.NumberSequenceSplit;

/// <summary>Tests for the <see cref="SplitsAssignment{TSplit}"/>. Java has no test class for it.</summary>
public class SplitsAssignmentTest
{
    [Fact]
    public void TestSingleSplit()
    {
        TestingSplit split = new("a");

        var assignment = new SplitsAssignment<TestingSplit>(split, 3);

        (int subtask, IList<TestingSplit> splits) = Assert.Single(assignment.Assignment);
        Assert.Equal(3, subtask);
        Assert.Same(split, Assert.Single(splits));
    }

    [Fact]
    public void TestToString() =>
        Assert.Equal(
            "{3=[NumberSequenceSplit [1, 2] (a)]}",
            new SplitsAssignment<NumberSequenceSplit>(new NumberSequenceSplit("a", 1, 2), 3).ToString());
}
