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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Checkpoint;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Test snapshot state with <see cref="WrappingFunction{T}"/>. Java's test of the deprecated
/// <c>ListCheckpointed</c> is not ported, since the port doesn't have this interface.</summary>
public class WrappingFunctionSnapshotRestoreTest
{
    [Fact]
    public void TestSnapshotAndRestoreWrappedCheckpointedFunction()
    {
        OperatorSubtaskState snapshot;
        using (var testHarness = NewTestHarness(new InnerTestFun()))
        {
            testHarness.Setup();
            testHarness.Open();

            testHarness.ProcessElement(new StreamRecord<int>(5, 12L));

            // snapshot and restore from scratch
            snapshot = testHarness.Snapshot(0, 0);
        }

        var innerTestFun = new InnerTestFun();
        using (var testHarness = NewTestHarness(innerTestFun))
        {
            testHarness.Setup();
            testHarness.InitializeState(snapshot);
            testHarness.Open();

            Assert.True(innerTestFun.WasRestored);
        }
    }

    private static OneInputStreamOperatorTestHarness<int, int> NewTestHarness(InnerTestFun innerTestFun) =>
        new(new StreamMap<int, int>(new WrappingTestFun(new WrappingTestFun(innerTestFun))));

    private sealed class WrappingTestFun(IMapFunction<int, int> wrappedFunction)
        : WrappingFunction<IMapFunction<int, int>>(wrappedFunction), IMapFunction<int, int>
    {
        public int Map(int value) => value;
    }

    private sealed class InnerTestFun : AbstractRichFunction, IMapFunction<int, int>, ICheckpointedFunction
    {
        private IListState<int> _serializableListState = null!;

        public bool WasRestored { get; private set; }

        public void SnapshotState(IFunctionSnapshotContext context)
        {
            if (!WasRestored)
            {
                _serializableListState.Add(42);
            }
        }

        public void InitializeState(IFunctionInitializationContext context)
        {
            _serializableListState = context.OperatorStateStore.GetListState(
                new ListStateDescriptor<int>("test-state", IntSerializer.Instance));
            if (context.IsRestored)
            {
                Assert.Equal(new[] { 42 }, _serializableListState.Get());
                WasRestored = true;
            }
        }

        public int Map(int value) => value;
    }
}
