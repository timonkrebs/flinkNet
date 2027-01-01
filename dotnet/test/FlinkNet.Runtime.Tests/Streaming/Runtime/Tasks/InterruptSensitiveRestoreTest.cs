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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Fs;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.Execution;
using FlinkNet.Runtime.Io.Network;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.TaskManager;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Runtime.Io.Network;
using FlinkNet.Tests.Runtime.TaskManager;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>
/// This test checks that task restores that get stuck in the presence of interrupts are handled properly.
///
/// <para>In practice, reading from HDFS is interrupt sensitive: The HDFS code frequently deadlocks or
/// livelocks if it is interrupted.</para>
///
/// <para>PORT NOTE: Java's test uses one of the old sources, which the port doesn't have.</para>
/// </summary>
public sealed class InterruptSensitiveRestoreTest : IDisposable
{
    private readonly NettyShuffleEnvironment _shuffleEnvironment =
        new NettyShuffleEnvironmentBuilder().Build();

    public enum StateKind
    {
        OperatorManaged,
        OperatorRaw,
        KeyedManaged,
        KeyedRaw,
    }

    public void Dispose() => _shuffleEnvironment.Dispose();

    /// <summary>Java's <c>testRestoreWithInterruptOperatorManaged</c>, <c>…OperatorRaw</c>,
    /// <c>…KeyedManaged</c> and <c>…KeyedRaw</c>.</summary>
    [Theory]
    [InlineData(StateKind.OperatorManaged)]
    [InlineData(StateKind.OperatorRaw)]
    [InlineData(StateKind.KeyedManaged)]
    [InlineData(StateKind.KeyedRaw)]
    public void TestRestoreWithInterrupt(StateKind kind)
    {
        using var inRestore = new ManualResetEventSlim();
        var state = new CountingStateHandle { OnOpen = () => new InterruptLockingStream(inRestore) };
        var chain = new TestChain();
        var operatorId = new OperatorID();
        chain.Main(
                SimpleOperatorFactory.Of(new RestoringOperator()),
                StringSerializer.Instance,
                operatorId,
                StringSerializer.Instance)
            .With(config => config.SetStateKeySerializer(StringSerializer.Instance));
        var executionConfig = new ExecutionConfig();
        // a second interruption would end the loop
        executionConfig.SetTaskCancellationInterval(3_600_000);
        RuntimeTask task = new TestTaskBuilder(_shuffleEnvironment)
        {
            Invokable = typeof(OneInputStreamTask<string, string>),
            TaskConfiguration = chain.CreateTaskConfiguration(),
            TaskRestore = CreateTaskRestore(operatorId, state, kind),
            ExecutionConfig = executionConfig,
        }.Build();

        // start the task and wait until it is in "restore"
        task.StartTaskThread();
        inRestore.WaitOrTimeout();

        // trigger cancellation and signal to continue
        task.CancelExecution();

        task.WaitForEnd();
        Assert.Equal((ExecutionState.Canceled, null), (task.ExecutionState, task.FailureCause));
        Assert.Equal(1, state.Opened);
    }

    private static JobManagerTaskRestore CreateTaskRestore(
        OperatorID operatorId, IStreamStateHandle state, StateKind kind)
    {
        StateObjectCollection<IOperatorStateHandle> operatorState =
            StateObjectCollection.Singleton<IOperatorStateHandle>(new OperatorStreamStateHandle(
                new Dictionary<string, OperatorStateMetaInfo>
                {
                    [DefaultOperatorStateBackend.DefaultOperatorStateName] =
                        new([0], OperatorStateMode.SplitDistribute),
                },
                state));
        StateObjectCollection<IKeyedStateHandle> keyedState =
            StateObjectCollection.Singleton<IKeyedStateHandle>(
                new KeyGroupsStateHandle(new KeyGroupRangeOffsets(0, 0), state));
        var snapshot = new TaskStateSnapshot();
        snapshot.PutSubtaskStateByOperatorID(operatorId, kind switch
        {
            StateKind.OperatorManaged => new OperatorSubtaskState { ManagedOperatorState = operatorState },
            StateKind.OperatorRaw => new OperatorSubtaskState { RawOperatorState = operatorState },
            StateKind.KeyedManaged => new OperatorSubtaskState { ManagedKeyedState = keyedState },
            StateKind.KeyedRaw => new OperatorSubtaskState { RawKeyedState = keyedState },
            _ => throw new ArgumentOutOfRangeException(nameof(kind)),
        });
        return new JobManagerTaskRestore(1, snapshot);
    }

    private sealed class InterruptLockingStream(ManualResetEventSlim inRestore) : FSDataInputStream
    {
        private volatile bool _isClosed;

        public override bool CanRead => true;

        public override bool CanSeek => true;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => 0;
            set => Seek(value);
        }

        public override void Seek(long desired)
        {
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override long GetPos() => 0;

        public override int Read(byte[] buffer, int offset, int count)
        {
            inRestore.Set();

            // this mimics what happens in the HDFS client code.
            // an interrupt on a waiting object leads to an infinite loop
            do
            {
                try
                {
                    Thread.Sleep(Timeout.Infinite);
                }
                catch (ThreadInterruptedException)
                {
                    // go on, unless the stream is closed
                }
            }
            while (!_isClosed);

            throw new EndOfStreamException();
        }

        public override void Flush() => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        protected override void Dispose(bool disposing)
        {
            _isClosed = true;
            base.Dispose(disposing);
        }
    }

    private sealed class RestoringOperator
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>
    {
        public void ProcessElement(StreamRecord<string> element) => throw new NotSupportedException();

        // raw keyed state is already read by timer service, all others to initialize the context...we only
        // need to trigger this manually.
        public override void InitializeState(IStateInitializationContext context) =>
            context.RawOperatorStateInputs.First().GetStream().ReadByte();
    }
}
