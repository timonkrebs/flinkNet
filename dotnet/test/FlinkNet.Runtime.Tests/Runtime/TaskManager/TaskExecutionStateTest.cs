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

using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.ExecutionGraphs;
using FlinkNet.Runtime.TaskManager;
using Xunit;

namespace FlinkNet.Tests.Runtime.TaskManager;

/// <summary>
/// Correctness tests for the equality and the hash code of <see cref="TaskExecutionState"/>.
///
/// <para>PORT NOTE: Java's other tests check the serialization, which the port does not have.</para>
/// </summary>
public class TaskExecutionStateTest
{
    [Fact]
    public void TestEqualsHashCode()
    {
        ExecutionAttemptID executionId = ExecutionAttemptID.RandomId();
        var error = new Exception("some test error message");
        var state = new TaskExecutionState(executionId, ExecutionState.Running, error);

        var same = new TaskExecutionState(executionId, ExecutionState.Running, error);
        Assert.Equal(state.GetHashCode(), same.GetHashCode());
        Assert.True(state.Equals(same));

        // not in Java
        Assert.True(IsEqual(new(executionId, ExecutionState.Running, new IOException())));
        Assert.False(IsEqual(new(executionId, ExecutionState.Running)));
        Assert.False(IsEqual(new(executionId, ExecutionState.Failed, error)));
        Assert.False(IsEqual(new(ExecutionAttemptID.RandomId(), ExecutionState.Running, error)));
        Assert.False(IsEqual(null));

        bool IsEqual(TaskExecutionState? other) => state.Equals(other);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestToString()
    {
        ExecutionAttemptID executionId = ExecutionAttemptID.RandomId();

        Assert.Equal(
            $"TaskExecutionState executionId={executionId}, state=Failed, error=System.IO.IOException: fubar",
            new TaskExecutionState(executionId, ExecutionState.Failed, new IOException("fubar")).ToString());
        Assert.Equal(
            $"TaskExecutionState executionId={executionId}, state=Running, error=(null)",
            new TaskExecutionState(executionId, ExecutionState.Running).ToString());
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestTerminalStates() =>
        Assert.Equal(
            [ExecutionState.Finished, ExecutionState.Canceled, ExecutionState.Failed],
            Enum.GetValues<ExecutionState>().Where(state => state.IsTerminal()));
}
