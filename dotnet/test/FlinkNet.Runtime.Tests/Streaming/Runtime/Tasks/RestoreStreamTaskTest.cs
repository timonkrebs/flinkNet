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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using StringTask = OneInputStreamTask<string, string>;

/// <summary>
/// Tests ensuring correct behaviour of <see cref="IManagedInitializationContext.IsRestored"/>.
///
/// <para>PORT NOTE: In Java's tests, an operator that is new in the job isn't restored. This is only so because
/// their state manager differs from the one of a TaskManager. As there, new operators learn from which
/// checkpoint the task starts, but don't get any state.</para>
/// </summary>
public class RestoreStreamTaskTest
{
    private static readonly OperatorID HeadOperatorId = new(42L, 42L);

    private static readonly OperatorID TailOperatorId = new(44L, 44L);

    private readonly SharedReference<Dictionary<OperatorID, long>> _restoredOperators = new([]);

    private readonly SharedReference<List<long>> _restoredCounters = new([]);

    [Fact]
    public void TestRestore()
    {
        JobManagerTaskRestore restore = CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, CounterOperator(), TailOperatorId, CounterOperator(), null);

        CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, CounterOperator(), TailOperatorId, CounterOperator(), restore);

        AssertRestored(HeadOperatorId, TailOperatorId);
        // Not in Java: what the operators have saved
        Assert.Equal([3, 3], _restoredCounters.Value);
    }

    [Fact]
    public void TestRestoreHeadWithNewId()
    {
        var newOperatorId = new OperatorID(4242L, 4242L);
        JobManagerTaskRestore restore = CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, CounterOperator(), TailOperatorId, CounterOperator(), null);

        CreateRunAndCheckpointOperatorChain(
            newOperatorId, CounterOperator(), TailOperatorId, CounterOperator(), restore);

        AssertRestored(newOperatorId, TailOperatorId);
        Assert.Equal([3], _restoredCounters.Value);
    }

    [Fact]
    public void TestRestoreTailWithNewId()
    {
        var newOperatorId = new OperatorID(4444L, 4444L);
        JobManagerTaskRestore restore = CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, CounterOperator(), TailOperatorId, CounterOperator(), null);

        CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, CounterOperator(), newOperatorId, CounterOperator(), restore);

        AssertRestored(HeadOperatorId, newOperatorId);
        Assert.Equal([3], _restoredCounters.Value);
    }

    [Fact]
    public void TestRestoreAfterScaleUp()
    {
        JobManagerTaskRestore restore = CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, CounterOperator(), TailOperatorId, CounterOperator(), null);
        // test empty state in case of scale up
        restore.TaskStateSnapshot.PutSubtaskStateByOperatorID(
            HeadOperatorId, new OperatorSubtaskState());

        CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, CounterOperator(), TailOperatorId, CounterOperator(), restore);

        AssertRestored(HeadOperatorId, TailOperatorId);
    }

    [Fact]
    public void TestRestoreWithoutState()
    {
        JobManagerTaskRestore restore = CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, StatelessOperator(), TailOperatorId, CounterOperator(), null);

        CreateRunAndCheckpointOperatorChain(
            HeadOperatorId, StatelessOperator(), TailOperatorId, CounterOperator(), restore);

        AssertRestored(HeadOperatorId, TailOperatorId);
    }

    /// <summary>Checks which operators have been restored, and that they know the checkpoint.</summary>
    private void AssertRestored(params OperatorID[] operatorIds) =>
        Assert.Equal(operatorIds.ToDictionary(id => id, _ => 1L), _restoredOperators.Value);

    private CountingOperator CounterOperator() => new(_restoredOperators, _restoredCounters);

    private RestoreWatchOperator StatelessOperator() => new(_restoredOperators);

    private static JobManagerTaskRestore CreateRunAndCheckpointOperatorChain(
        OperatorID headId,
        RestoreWatchOperator headOperator,
        OperatorID tailId,
        RestoreWatchOperator tailOperator,
        JobManagerTaskRestore? restore)
    {
        const long CheckpointId = 1L;
        var chain = new TestChain();
        chain.Main<string>(
                SimpleOperatorFactory.Of(headOperator),
                StringSerializer.Instance,
                headId,
                StringSerializer.Instance)
            .Chain(tailOperator, StringSerializer.Instance, tailId)
            .Send();
        using StreamTaskMailboxTestHarness<StringTask> testHarness =
            new StreamTaskTestHarnessBuilder(chain) { TaskStateManager = new TestTaskStateManager(restore) }
                .AddInput(StringSerializer.Instance)
                .Build(environment => new StringTask(environment));

        testHarness.ProcessElement(new StreamRecord<string>("10"));
        testHarness.ProcessElement(new StreamRecord<string>("20"));
        testHarness.ProcessElement(new StreamRecord<string>("30"));
        Assert.Equal(
            ["10", "20", "30"], TestHarnessUtil.GetRawElementsFromOutput<string>(testHarness.Output));

        Task checkpoint = testHarness.Task.TriggerCheckpointAsync(
            new CheckpointMetaData(CheckpointId, 1L), CheckpointOptions.ForCheckpointWithDefaultLocation());
        testHarness.ProcessAll();
        Assert.True(checkpoint.IsCompletedSuccessfully);
        WaitFor(testHarness.TaskStateManager.FirstReport);

        testHarness.WaitForTaskCompletion();
        testHarness.FinishProcessing();
        TaskStateSnapshot stateHandles =
            testHarness.TaskStateManager.Reports[CheckpointId].AcknowledgedState!;
        Assert.Equal(2, stateHandles.SubtaskStateMappings.Count());
        return new JobManagerTaskRestore(CheckpointId, stateHandles);
    }

    private static void WaitFor(Task future) => future.OrTimeout().GetAwaiter().GetResult();

    /// <summary>Records from which checkpoint it is restored.</summary>
    private class RestoreWatchOperator(SharedReference<Dictionary<OperatorID, long>> restoredOperators)
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public virtual void ProcessElement(StreamRecord<string> element) => Output.Collect(element);

        public override void InitializeState(IStateInitializationContext context)
        {
            // Restored context id should be set iff is restored
            Assert.Equal(context.IsRestored, context.RestoredCheckpointId is not null);
            if (context.RestoredCheckpointId is { } checkpointId)
            {
                restoredOperators.Value.Add(OperatorID, checkpointId);
            }
        }
    }

    /// <summary>Operator that counts processed messages and keeps result on state.</summary>
    private sealed class CountingOperator(
        SharedReference<Dictionary<OperatorID, long>> restoredOperators,
        SharedReference<List<long>> restoredCounters)
        : RestoreWatchOperator(restoredOperators)
    {
        private IListState<long> _counterState = null!;

        private long _counter;

        public override void ProcessElement(StreamRecord<string> element)
        {
            _counter++;
            base.ProcessElement(element);
        }

        public override void InitializeState(IStateInitializationContext context)
        {
            base.InitializeState(context);
            _counterState = context.OperatorStateStore.GetListState(
                new ListStateDescriptor<long>("counter-state", LongSerializer.Instance));
            if (context.IsRestored)
            {
                foreach (long value in _counterState.Get()!)
                {
                    _counter += value;
                    restoredCounters.Value.Add(value);
                }

                _counterState.Clear();
            }
        }

        public override void SnapshotState(IStateSnapshotContext context) => _counterState.Add(_counter);
    }
}
