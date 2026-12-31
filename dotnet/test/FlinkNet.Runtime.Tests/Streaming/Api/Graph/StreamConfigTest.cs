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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;
using Attribute = FlinkNet.Api.Common.Attributes.Attribute;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Tests.Streaming.Api.Graph;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Test for <see cref="StreamConfig"/>. Except for the first test, they are not in Java.</summary>
public class StreamConfigTest
{
    private readonly StreamConfig _streamConfig = new(new Configuration());

    /// <summary>The configurations of the other operators in the chain follow with the tasks.</summary>
    [Fact]
    public void TestClearInitialConfigs()
    {
        _streamConfig.SetStreamOperator(new StreamFilter<int>(new Limit(3)));

        Assert.NotNull(_streamConfig.GetStreamOperatorFactory<IStreamOperatorFactory>());
        Assert.NotNull(_streamConfig.GetStreamOperatorFactoryClass());

        // StreamOperatorFactory should be cleared after clearInitialConfigs, but the factory class shouldn't
        // be cleared.
        _streamConfig.ClearInitialConfigs();
        Assert.DoesNotContain("serializedUDF", _streamConfig.Configuration.KeySet());
        var exception = Assert.Throws<StreamTaskException>(
            _streamConfig.GetStreamOperatorFactory<IStreamOperatorFactory>);
        Assert.IsType<InvalidOperationException>(exception.InnerException);
        Assert.Equal("serializedUDF has been removed.", exception.InnerException.Message);
        Assert.Equal(
            typeof(SimpleUdfStreamOperatorFactory<int>), _streamConfig.GetStreamOperatorFactoryClass());
    }

    /// <summary>Every parallel instance of an operator gets its own function.</summary>
    [Fact]
    public void TestEachReaderGetsItsOwnFunction()
    {
        var function = new Limit(3);
        _streamConfig.SetStreamOperator(new StreamFilter<int>(function));

        // too late to have an effect
        function.Rest--;

        Limit first = GetFunction();
        Limit second = GetFunction();
        first.Rest--;

        Assert.Equal(2, first.Rest);
        Assert.Equal(3, second.Rest);

        Limit GetFunction() =>
            Assert.IsType<Limit>(
                Assert.IsType<StreamFilter<int>>(_streamConfig.GetStreamOperator<int>()).UserFunction);
    }

    [Fact]
    public void TestObjectsThatCannotBeCopied()
    {
        using var file = new MemoryStream();

        var exception = Assert.Throws<StreamTaskException>(
            () => _streamConfig.SetStreamOperator(new StreamFilter<int>(new WithResource(file))));

        Assert.Equal("Could not copy object for key serializedUDF.", exception.Message);
        Assert.IsType<InvalidProgramException>(exception.InnerException);
        Assert.Null(_streamConfig.GetStreamOperatorFactoryClass());
    }

    [Fact]
    public void TestDefaults()
    {
        Assert.Equal(-1, _streamConfig.VertexID);
        Assert.Equal(0, _streamConfig.ChainIndex);
        Assert.Equal(0, _streamConfig.NumberOfNetworkInputs);
        Assert.Equal(0, _streamConfig.NumberOfOutputs);
        Assert.False(_streamConfig.IsChainStart);
        Assert.False(_streamConfig.IsChainEnd);
        Assert.False(_streamConfig.IsGraphContainingLoops);
        Assert.Null(_streamConfig.OperatorName);
        Assert.Throws<InvalidOperationException>(() => _streamConfig.OperatorID);
        Assert.Null(_streamConfig.GetStreamOperatorFactory<IStreamOperatorFactory>());
        Assert.Null(_streamConfig.GetStreamOperatorFactoryClass());
        Assert.Null(_streamConfig.GetStateBackend());
        Assert.Null(_streamConfig.GetCheckpointStorage());
        Assert.Null(_streamConfig.GetTimerServiceProvider());
        Assert.Null(_streamConfig.GetStatePartitioner(0));
        Assert.Null(_streamConfig.GetStateKeySerializer());
        Assert.Null(_streamConfig.GetTypeSerializerOut<int>());
        Assert.Null(_streamConfig.GetTypeSerializerSideOut(new OutputTag<int>("late")));
        Assert.Null(_streamConfig.GetAttribute());
        Assert.Empty(_streamConfig.GetInputs());
        Assert.Empty(_streamConfig.GetAdditionalMetricVariables());
        Assert.Equal(
            "\n=======================Stream Config======================="
                + "\nNumber of non-chained inputs: 0\nNumber of non-chained outputs: 0\nOperator: Missing",
            _streamConfig.ToString());
    }

    [Fact]
    public void TestValues()
    {
        var operatorID = new OperatorID();
        _streamConfig.VertexID = 5;
        _streamConfig.ChainIndex = 2;
        _streamConfig.NumberOfNetworkInputs = 1;
        _streamConfig.NumberOfOutputs = 3;
        _streamConfig.SetChainStart();
        _streamConfig.SetChainEnd();
        _streamConfig.IsGraphContainingLoops = true;
        _streamConfig.OperatorName = "Filter";
        _streamConfig.OperatorID = operatorID;
        _streamConfig.SetStreamOperator(new StreamFilter<int>(new Limit(3)));

        // whoever gets the configuration reads the same values
        var streamConfig = new StreamConfig(_streamConfig.Configuration);
        Assert.Equal(5, streamConfig.VertexID);
        Assert.Equal(2, streamConfig.ChainIndex);
        Assert.Equal(1, streamConfig.NumberOfNetworkInputs);
        Assert.Equal(3, streamConfig.NumberOfOutputs);
        Assert.True(streamConfig.IsChainStart);
        Assert.True(streamConfig.IsChainEnd);
        Assert.True(streamConfig.IsGraphContainingLoops);
        Assert.Equal("Filter", streamConfig.OperatorName);
        Assert.Equal(operatorID, streamConfig.OperatorID);
        Assert.EndsWith(
            "\nNumber of non-chained inputs: 1\nNumber of non-chained outputs: 3"
                + "\nOperator: SimpleUdfStreamOperatorFactory",
            streamConfig.ToString());
    }

    [Fact]
    public void TestObjects()
    {
        var late = new OutputTag<long>("late");
        _streamConfig.SetTypeSerializerOut(IntSerializer.Instance);
        _streamConfig.SetTypeSerializerSideOut(late, LongSerializer.Instance);
        _streamConfig.SetStateKeySerializer(StringSerializer.Instance);
        _streamConfig.SetStatePartitioner(1, new TestKeySelector<int, string>(value => "key " + value));
        _streamConfig.SetCheckpointStorage(new JobManagerCheckpointStorage(1234));
        _streamConfig.SetTimerServiceProvider(new TimerServiceProvider());
        _streamConfig.SetAttribute(new Attribute.Builder().SetNoOutputUntilEndOfInput(true).Build());
        _streamConfig.SetAdditionalMetricVariables(new Dictionary<string, string> { ["<table>"] = "orders" });

        Assert.Equal(IntSerializer.Instance, _streamConfig.GetTypeSerializerOut<int>());
        Assert.Equal(LongSerializer.Instance, _streamConfig.GetTypeSerializerSideOut(late));
        Assert.Null(_streamConfig.GetTypeSerializerSideOut(new OutputTag<long>("other")));
        Assert.Equal(StringSerializer.Instance, _streamConfig.GetStateKeySerializer());
        Assert.Null(_streamConfig.GetStatePartitioner(0));
        Assert.Equal(
            "key 5",
            Assert.IsType<StatePartitioner<int, string>>(_streamConfig.GetStatePartitioner(1))
                .KeySelector.GetKey(5));
        Assert.Equal(
            1234,
            Assert.IsType<JobManagerCheckpointStorage>(_streamConfig.GetCheckpointStorage()).MaxStateSize);
        Assert.IsType<TimerServiceProvider>(_streamConfig.GetTimerServiceProvider());
        Assert.True(_streamConfig.GetAttribute()!.IsNoOutputUntilEndOfInput);
        Assert.Equal(
            new Dictionary<string, string> { ["<table>"] = "orders" },
            _streamConfig.GetAdditionalMetricVariables());

        // these serializers can be removed again
        _streamConfig.SetTypeSerializerOut(null);
        _streamConfig.SetStateKeySerializer(null);
        Assert.Null(_streamConfig.GetTypeSerializerOut<int>());
        Assert.Null(_streamConfig.GetStateKeySerializer());
    }

    [Fact]
    public void TestInputs()
    {
        _streamConfig.SetupNetworkInputs(IntSerializer.Instance, StringSerializer.Instance);

        Assert.Equal(IntSerializer.Instance, _streamConfig.GetTypeSerializerIn<int>(0));
        Assert.Equal(StringSerializer.Instance, _streamConfig.GetTypeSerializerIn<string>(1));
        Assert.Equal(
            "Input [2] was assumed to be network input",
            Assert.Throws<InvalidOperationException>(
                () => _streamConfig.GetTypeSerializerIn<string>(2)).Message);

        _streamConfig.SetInputs(
            new StreamConfig.NetworkInputConfig(
                IntSerializer.Instance, 0, StreamConfig.InputRequirement.Sorted),
            new StreamConfig.NetworkInputConfig(IntSerializer.Instance, 1));

        Assert.Equal(
            new[] { true, false }, _streamConfig.GetInputs().Select(StreamConfig.RequiresSorting));
    }

    [Fact]
    public void TestStateBackendAndManagedMemory()
    {
        var jobConfiguration = new Configuration();
        var clusterConfiguration = new Configuration();
        _streamConfig.SetStateBackend(new HashMapStateBackend());
        _streamConfig.SetManagedMemoryFractionOperatorOfUseCase(ManagedMemoryUseCase.StateBackend, 1.0);
        _streamConfig.SetManagedMemoryFractionOperatorOfUseCase(ManagedMemoryUseCase.Operator, 0.25);

        // this state backend doesn't use managed memory
        Assert.IsType<HashMapStateBackend>(_streamConfig.GetStateBackend());
        Assert.Equal(0.0, GetFraction(ManagedMemoryUseCase.StateBackend));
        Assert.Equal(0.25, GetFraction(ManagedMemoryUseCase.Operator));

        // otherwise, the weights are the same
        _streamConfig.SetStateBackend(new RecordingStateBackend { UseManagedMemory = true });
        Assert.Equal(0.5, GetFraction(ManagedMemoryUseCase.StateBackend));
        Assert.Equal(0.125, GetFraction(ManagedMemoryUseCase.Operator));
        Assert.Equal(0.0, GetFraction(ManagedMemoryUseCase.Python));

        double GetFraction(ManagedMemoryUseCase useCase) =>
            _streamConfig.GetManagedMemoryFractionOperatorUseCaseOfSlot(
                useCase, jobConfiguration, clusterConfiguration);
    }

    [Theory]
    [InlineData(-0.1, "-0.1")]
    [InlineData(1.1, "1.1")]
    [InlineData(double.NaN, "NaN")]
    public void TestInvalidFraction(double fraction, string text)
    {
        var exception = Assert.Throws<ArgumentException>(
            () => _streamConfig.SetManagedMemoryFractionOperatorOfUseCase(
                ManagedMemoryUseCase.Operator, fraction));

        Assert.StartsWith(
            $"managedMemFraction.Operator should be in range [0.0, 1.0], but was: {text}", exception.Message);
    }

    /// <summary>The configuration can still be logged.</summary>
    [Fact]
    public void TestConfigurationWithObjectsHasText()
    {
        _streamConfig.OperatorName = "Filter";
        _streamConfig.SetStreamOperator(new StreamFilter<int>(new Limit(3)));

        Assert.Contains("operatorName", _streamConfig.Configuration.ToString());
        Assert.Equal("Filter", _streamConfig.Configuration.ToMap()["operatorName"]);
    }

    /// <summary>Accepts a limited number of values.</summary>
    private sealed class Limit(int limit) : IFilterFunction<int>
    {
        public int Rest { get; set; } = limit;

        public bool Filter(int value) => Rest-- > 0;
    }

    private sealed class WithResource(Stream resource) : IFilterFunction<int>
    {
        public bool Filter(int value) => resource.CanRead;
    }

    private sealed class TimerServiceProvider : IInternalTimeServiceManager.IProvider
    {
        public IInternalTimeServiceManager<TKey> Create<TKey>(
            FlinkNet.Runtime.Metrics.Groups.TaskIOMetricGroup taskIOMetricGroup,
            IPriorityQueueSetFactory factory,
            KeyGroupRange keyGroupRange,
            IKeyContext<TKey> keyContext,
            IProcessingTimeService processingTimeService,
            IEnumerable<KeyGroupStatePartitionStreamProvider> rawKeyedStates,
            IStreamTaskCancellationContext cancellationContext) => throw new NotSupportedException();
    }
}
