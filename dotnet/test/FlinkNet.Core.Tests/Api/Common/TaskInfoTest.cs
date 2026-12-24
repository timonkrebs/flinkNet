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

using FlinkNet.Api.Common;
using Xunit;

namespace FlinkNet.Tests.Api.Common;

public class TaskInfoTest
{
    [Fact]
    public void TestTaskInfo()
    {
        ITaskInfo taskInfo = new TaskInfoImpl("task", 128, 1, 3, 2, "allocation");

        Assert.Equal("task", taskInfo.TaskName);
        Assert.Equal(128, taskInfo.MaxNumberOfParallelSubtasks);
        Assert.Equal(1, taskInfo.IndexOfThisSubtask);
        Assert.Equal(3, taskInfo.NumberOfParallelSubtasks);
        Assert.Equal(2, taskInfo.AttemptNumber);
        Assert.Equal("task (2/3)#2", taskInfo.TaskNameWithSubtasks);
        Assert.Equal("allocation", taskInfo.AllocationIDAsString);
        Assert.Equal("UNKNOWN", new TaskInfoImpl("task", 1, 0, 1, 0).AllocationIDAsString);
    }

    /// <summary>If several arguments are invalid, the message is about the same one as in Java.</summary>
    [Theory]
    [InlineData(0, -1, 0, -1, "Task index must be a non-negative number.")]
    [InlineData(0, 0, 1, -1, "Max parallelism must be a positive number.")]
    [InlineData(1, 2, 2, -1, "Max parallelism must be >= than parallelism.")]
    [InlineData(1, 0, 0, -1, "Parallelism must be a positive number.")]
    [InlineData(1, 1, 1, -1, "Task index must be less than parallelism.")]
    [InlineData(1, 0, 1, -1, "Attempt number must be a non-negative number.")]
    public void TestInvalidNumbers(
        int maxParallelism, int index, int parallelism, int attemptNumber, string message)
    {
        var e = Assert.Throws<ArgumentException>(
            () => new TaskInfoImpl(null!, maxParallelism, index, parallelism, attemptNumber));

        Assert.Equal(message, e.Message);
    }

    [Fact]
    public void TestNullNames()
    {
        Assert.Throws<ArgumentNullException>("taskName", () => new TaskInfoImpl(null!, 1, 0, 1, 0));
        Assert.Throws<ArgumentNullException>(
            "allocationIDAsString", () => new TaskInfoImpl("task", 1, 0, 1, 0, null!));
    }
}
