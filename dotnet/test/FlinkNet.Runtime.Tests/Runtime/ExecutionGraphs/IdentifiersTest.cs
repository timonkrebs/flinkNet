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
using FlinkNet.Runtime.Io.Network.Partition;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.Scheduler.Strategy;
using FlinkNet.Runtime.State;
using Xunit;

namespace FlinkNet.Tests.Runtime.ExecutionGraphs;

/// <summary>Not in Java: tests for the classes that identify the parts of a job.</summary>
public class IdentifiersTest
{
    private readonly ExecutionGraphID _graph = new();
    private readonly JobVertexID _vertex = new(1, 2);

    [Fact]
    public void TestExecutionVertexID()
    {
        var id = new ExecutionVertexID(_vertex, 3);

        Assert.Equal(id, new ExecutionVertexID(new JobVertexID(1, 2), 3));
        Assert.Equal(id.GetHashCode(), new ExecutionVertexID(new JobVertexID(1, 2), 3).GetHashCode());
        Assert.NotEqual(id, new ExecutionVertexID(_vertex, 4));
        Assert.NotEqual(id, new ExecutionVertexID(new JobVertexID(1, 3), 3));
        Assert.Equal($"{_vertex}_3", id.ToString());
        Assert.Throws<ArgumentException>(() => new ExecutionVertexID(_vertex, -1));
    }

    [Fact]
    public void TestExecutionAttemptID()
    {
        var subtask = new ExecutionVertexID(_vertex, 3);
        var id = new ExecutionAttemptID(_graph, subtask, 5);

        Assert.Equal(5, id.AttemptNumber);
        Assert.Equal(3, id.SubtaskIndex);
        Assert.Equal(_vertex, id.JobVertexId);
        Assert.Equal(id, new ExecutionAttemptID(_graph, new ExecutionVertexID(_vertex, 3), 5));
        Assert.NotEqual(id, new ExecutionAttemptID(_graph, subtask, 6));
        Assert.NotEqual(id, new ExecutionAttemptID(_graph, new ExecutionVertexID(_vertex, 4), 5));
        Assert.NotEqual(id, new ExecutionAttemptID(new ExecutionGraphID(), subtask, 5));
        Assert.Equal($"{_graph}_{_vertex}_3_5", id.ToString());
        Assert.ThrowsAny<ArgumentException>(() => new ExecutionAttemptID(_graph, subtask, -1));
    }

    [Fact]
    public void TestIntermediateResultPartitionID()
    {
        var dataSet = new IntermediateDataSetID();
        var id = new IntermediateResultPartitionID(dataSet, 7);

        Assert.Equal(7, id.PartitionNumber);
        Assert.Equal(id, new IntermediateResultPartitionID(dataSet, 7));
        Assert.NotEqual(id, new IntermediateResultPartitionID(dataSet, 8));
        Assert.NotEqual(id, new IntermediateResultPartitionID(new IntermediateDataSetID(), 7));
        Assert.Equal($"{dataSet}#7", id.ToString());
    }

    [Fact]
    public void TestIndexRange()
    {
        var range = new ResultSubpartitionIndexSet(new IndexRange(2, 4));

        Assert.Equal(3, range.Size);
        Assert.Equal([2, 3, 4], range.Values);
        Assert.Equal([false, true, true, true, false], Enumerable.Range(1, 5).Select(range.Contains));
        Assert.Equal("[2, 4]", range.ToString());
        Assert.Equal(range, new ResultSubpartitionIndexSet(2, 4));
        Assert.NotEqual(range, new ResultSubpartitionIndexSet(2, 5));
        Assert.NotEqual<object>(range, new IndexRange(2, 4));
        Assert.Equal(1, new IndexRange(2, 2).Size);
        Assert.ThrowsAny<ArgumentException>(() => new IndexRange(-1, 4));
        Assert.ThrowsAny<ArgumentException>(() => new IndexRange(2, 1));
    }

    [Fact]
    public void TestCheckpointStorageLocationReference()
    {
        var reference = new CheckpointStorageLocationReference([1, 0xab]);

        Assert.False(reference.IsDefaultReference);
        Assert.Equal(reference, new CheckpointStorageLocationReference([1, 0xab]));
        Assert.Equal(
            reference.GetHashCode(), new CheckpointStorageLocationReference([1, 0xab]).GetHashCode());
        Assert.NotEqual(reference, new CheckpointStorageLocationReference([1, 0xac]));
        Assert.NotEqual(reference, CheckpointStorageLocationReference.Default);
        Assert.Equal("01ab", reference.ToString());

        Assert.True(CheckpointStorageLocationReference.Default.IsDefaultReference);
        Assert.Empty(CheckpointStorageLocationReference.Default.ReferenceBytes);
        Assert.Equal("(default)", CheckpointStorageLocationReference.Default.ToString());
        Assert.Throws<ArgumentException>(() => new CheckpointStorageLocationReference([]));
    }
}
