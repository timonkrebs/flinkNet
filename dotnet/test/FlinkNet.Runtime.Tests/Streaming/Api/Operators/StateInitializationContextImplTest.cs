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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Fs;
using FlinkNet.Core.Memory;
using FlinkNet.Metrics.Groups;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Memory;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="StateInitializationContextImpl"/>.</summary>
public sealed class StateInitializationContextImplTest : IDisposable
{
    private const int NumHandles = 10;

    private readonly StateInitializationContextImpl _initializationContext;

    private readonly CloseableRegistry _closableRegistry = new();

    private readonly List<ObservedInputStream> _openedStreams = [];

    private readonly int _writtenKeyGroups;

    private readonly HashSet<int> _writtenOperatorStates = [];

    public StateInitializationContextImplTest()
    {
        var keyedStateHandles = new List<IKeyedStateHandle>(NumHandles);
        int prev = 0;
        for (int i = 0; i < NumHandles; ++i)
        {
            using var output = new MemoryStream();
            int end = prev + (i % 4);
            var dov = new DataOutputViewStreamWrapper(output);
            var offsets = new KeyGroupRangeOffsets(
                i == 9 ? KeyGroupRange.EmptyKeyGroupRange : new KeyGroupRange(prev, end));
            prev = end + 1;
            foreach (int kg in offsets.KeyGroupRange)
            {
                offsets.SetKeyGroupOffset(kg, output.Position);
                dov.WriteInt(kg);
                ++_writtenKeyGroups;
            }

            keyedStateHandles.Add(new KeyGroupsStateHandle(offsets, CreateHandle("kg-" + i, output)));
        }

        var operatorStateHandles = new List<IOperatorStateHandle>(NumHandles);
        for (int i = 0; i < NumHandles; ++i)
        {
            using var output = new MemoryStream();
            var dov = new DataOutputViewStreamWrapper(output);
            var offsets = new List<long>();
            for (int s = 0; s < i % 4; ++s)
            {
                offsets.Add(output.Position);
                int val = (i * NumHandles) + s;
                dov.WriteInt(val);
                _writtenOperatorStates.Add(val);
            }

            operatorStateHandles.Add(new OperatorStreamStateHandle(
                new Dictionary<string, OperatorStateMetaInfo>
                {
                    [DefaultOperatorStateBackend.DefaultOperatorStateName] =
                        new([.. offsets], OperatorStateMode.SplitDistribute),
                },
                CreateHandle("os-" + i, output)));
        }

        var operatorID = new OperatorID();
        var taskStateSnapshot = new TaskStateSnapshot();
        taskStateSnapshot.PutSubtaskStateByOperatorID(
            operatorID,
            new OperatorSubtaskState
            {
                RawOperatorState = new StateObjectCollection<IOperatorStateHandle>(operatorStateHandles),
                RawKeyedState = new StateObjectCollection<IKeyedStateHandle>(keyedStateHandles),
            });

        var environment = new TestEnvironment
        {
            TaskInfo = new FlinkNet.Api.Common.TaskInfoImpl("test", prev, 0, 1, 0),
            TaskStateManager = new TestTaskStateManager(new JobManagerTaskRestore(0, taskStateSnapshot)),
        };

        IStreamOperatorStateContext stateContext =
            new StreamTaskStateInitializerImpl(environment, new HashMapStateBackend())
                .StreamOperatorStateContext(
                    operatorID,
                    "TestOperatorClass",
                    new TestProcessingTimeService(),
                    IntSerializer.Instance,
                    _closableRegistry,
                    new UnregisteredMetricsGroup(),
                    1.0,
                    // otherwise, the timers would read the raw keyed state
                    isUsingCustomRawKeyedState: true);

        _initializationContext = new StateInitializationContextImpl(
            stateContext.RestoredCheckpointId,
            stateContext.OperatorStateBackend,
            new DefaultKeyedStateStore(
                stateContext.KeyedStateBackend!, new ConfigSerializerFactory(new SerializerConfigImpl())),
            stateContext.RawKeyedStateInputs,
            stateContext.RawOperatorStateInputs);
    }

    /// <summary>Reading from a stream that is already closed fails.</summary>
    private ObservedStateHandle CreateHandle(string name, MemoryStream data) =>
        new(new ByteStreamStateHandle(name, data.ToArray()), onRead: () => { }, _openedStreams.Add);

    public void Dispose() => _closableRegistry.Dispose();

    [Fact]
    public void GetOperatorStateStreams()
    {
        int i = 0;
        int s = 0;
        foreach (StatePartitionStreamProvider streamProvider in _initializationContext.RawOperatorStateInputs)
        {
            if (0 == i % 4)
            {
                ++i;
            }

            using (Stream stream = streamProvider.GetStream())
            {
                Assert.Equal((i * NumHandles) + s, new DataInputViewStreamWrapper(stream).ReadInt());
            }

            ++s;
            if (s == i % 4)
            {
                s = 0;
                ++i;
            }
        }
        Assert.Equal(NumHandles, i);
    }

    [Fact]
    public void GetKeyedStateStreams()
    {
        int readKeyGroupCount = 0;
        foreach (KeyGroupStatePartitionStreamProvider stateStreamProvider in
            _initializationContext.RawKeyedStateInputs)
        {
            using Stream stream = stateStreamProvider.GetStream();
            Assert.Equal(stateStreamProvider.KeyGroupId, new DataInputViewStreamWrapper(stream).ReadInt());
            ++readKeyGroupCount;
        }
        Assert.Equal(_writtenKeyGroups, readKeyGroupCount);
    }

    [Fact]
    public void GetOperatorStateStore()
    {
        var readStates = new HashSet<int>();
        foreach (StatePartitionStreamProvider streamProvider in _initializationContext.RawOperatorStateInputs)
        {
            using Stream stream = streamProvider.GetStream();
            Assert.True(readStates.Add(new DataInputViewStreamWrapper(stream).ReadInt()));
        }
        Assert.Equal(_writtenOperatorStates, readStates);
        Assert.Empty(_initializationContext.OperatorStateStore.GetRegisteredStateNames());
    }

    [Fact]
    public void Close()
    {
        int count = 0;
        const int stopCount = NumHandles / 2;
        bool isClosed = false;

        Assert.Throws<IOException>(() =>
        {
            foreach (KeyGroupStatePartitionStreamProvider stateStreamProvider in
                _initializationContext.RawKeyedStateInputs)
            {
                if (count == stopCount)
                {
                    _closableRegistry.Dispose();
                    isClosed = true;
                }

                using Stream stream = stateStreamProvider.GetStream();
                var div = new DataInputViewStreamWrapper(stream);
                if (isClosed)
                {
                    Assert.Throws<IOException>(() => div.ReadInt());
                }
                else
                {
                    Assert.Equal(stateStreamProvider.KeyGroupId, div.ReadInt());
                    ++count;
                }
            }
        });

        Assert.True(isClosed);
        Assert.Equal(stopCount, count);
        Assert.All(_openedStreams, stream => Assert.NotEqual(0, stream.Closed));
    }

    /// <summary>Not in Java. At most one stream is open at a time, and all are closed at the end.</summary>
    [Fact]
    public void TestClosesStreams()
    {
        foreach (StatePartitionStreamProvider provider in _initializationContext.RawOperatorStateInputs)
        {
            Assert.All(_openedStreams.SkipLast(1), stream => Assert.Equal(1, stream.Closed));
            provider.GetStream().Dispose();
            Assert.Equal(0, _openedStreams[^1].Closed);
        }

        // all partitions of a file are read from the same stream
        int filesWithPartitions =
            _writtenOperatorStates.Select(value => value / NumHandles).Distinct().Count();
        Assert.Equal(filesWithPartitions, _openedStreams.Count);

        // the state is still there for a second iteration
        Assert.Equal(_writtenOperatorStates.Count, _initializationContext.RawOperatorStateInputs.Count());

        _closableRegistry.Dispose();
        Assert.All(_openedStreams, stream => Assert.Equal(1, stream.Closed));
    }

    /// <summary>Not in Java. An operator does not have to read a partition completely.</summary>
    [Fact]
    public void TestPartitionsThatAreNotRead()
    {
        var values = new List<int>();
        int partitions = 0;
        foreach (StatePartitionStreamProvider provider in _initializationContext.RawOperatorStateInputs)
        {
            if (partitions++ % 2 == 1)
            {
                values.Add(new DataInputViewStreamWrapper(provider.GetStream()).ReadInt());
            }
        }

        Assert.Equal(_writtenOperatorStates.Where((_, index) => index % 2 == 1), values);
    }

    /// <summary>Not in Java, which closes the stream before one can read from it.</summary>
    [Fact]
    public void TestLastStreamStaysOpen()
    {
        Stream last = _initializationContext.RawOperatorStateInputs.Last().GetStream();
        Assert.Equal(_writtenOperatorStates.Max(), new DataInputViewStreamWrapper(last).ReadInt());
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestIsRestored()
    {
        IManagedInitializationContext restored = _initializationContext;
        Assert.True(restored.IsRestored);
        Assert.Equal(0, restored.RestoredCheckpointId);

        IManagedInitializationContext notRestored = new StateInitializationContextImpl(
            null, _initializationContext.OperatorStateStore, null, [], []);
        Assert.False(notRestored.IsRestored);
        Assert.Null(notRestored.RestoredCheckpointId);
    }

    /// <summary>Not in Java, which returns null instead of a store.</summary>
    [Fact]
    public void TestKeyedStateOfOperatorWithoutKeys()
    {
        var context = new StateInitializationContextImpl(
            null, _initializationContext.OperatorStateStore, keyedStateStore: null, [], []);

        Exception[] exceptions =
        [
            Assert.Throws<InvalidOperationException>(() => context.KeyedStateStore),
            Assert.Throws<InvalidOperationException>(() => context.RawKeyedStateInputs),
        ];
        Assert.All(exceptions, exception => Assert.Equal(
            "Attempt to access keyed state from non-keyed operator.", exception.Message));
    }
}
