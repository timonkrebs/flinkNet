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
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Runtime.Accumulators;
using FlinkNet.Runtime.ExecutionGraphs;
using Xunit;

namespace FlinkNet.Tests.Runtime.Accumulators;

/// <summary>Tests for <see cref="AccumulatorRegistry"/>. Not in Java.</summary>
public class AccumulatorRegistryTest
{
    private readonly JobID _job = new();

    private readonly ExecutionAttemptID _task = ExecutionAttemptID.RandomId();

    [Fact]
    public void TestSnapshotDoesNotChange()
    {
        var registry = new AccumulatorRegistry(_job, _task);
        var counter = new IntCounter(3);
        registry.UserMap.Add("counter", counter);

        AccumulatorSnapshot snapshot = registry.GetSnapshot()!;
        counter.Add(4);
        registry.UserMap.Add("later", new IntCounter());

        Assert.Equal(_job, snapshot.JobID);
        Assert.Equal(_task, snapshot.ExecutionAttemptID);
        KeyValuePair<string, IAccumulator> copy = Assert.Single(snapshot.UserAccumulators);
        Assert.Equal("counter", copy.Key);
        Assert.Equal(3, Assert.IsType<IntCounter>(copy.Value).LocalValue);
    }

    [Fact]
    public void TestAccumulatorThatCannotBeCopied()
    {
        var registry = new AccumulatorRegistry(_job, _task);
        registry.UserMap.Add("broken", new BrokenAccumulator());

        Assert.Null(registry.GetSnapshot());
    }

    private sealed class BrokenAccumulator : IAccumulator<int, int>
    {
        public int LocalValue => 0;

        public void Add(int value)
        {
        }

        public void ResetLocal()
        {
        }

        public void Merge(IAccumulator<int, int> other)
        {
        }

        public IAccumulator<int, int> Clone() => throw new InvalidOperationException("expected");
    }
}
