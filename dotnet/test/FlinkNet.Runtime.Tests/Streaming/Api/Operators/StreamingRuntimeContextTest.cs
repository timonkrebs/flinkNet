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
using FlinkNet.Api.Common.ExternalResource;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.ExternalResource;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;
using V2 = FlinkNet.Api.Common.State.V2;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="StreamingRuntimeContext"/>. Java checks with a type of Kryo that the
/// configuration was applied, the port with a registered subclass.</summary>
public class StreamingRuntimeContextTest
{
    private readonly ExecutionConfig _config = new();

    private readonly RecordingKeyedStateStore _store = new();

    public StreamingRuntimeContextTest()
    {
        ((SerializerConfigImpl)_config.SerializerConfig).RegisterPojoType(typeof(SpecialTask));
    }

    [Fact]
    public void TestValueStateInstantiation()
    {
        var descr = new ValueStateDescriptor<TaskDescription>("name");
        CreateRuntimeContext().GetState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetSerializer());
    }

    [Fact]
    public void TestReducingStateInstantiation()
    {
        var descr = new ReducingStateDescriptor<TaskDescription>("name", (first, _) => first);
        CreateRuntimeContext().GetReducingState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetSerializer());
    }

    [Fact]
    public void TestAggregatingStateInstantiation()
    {
        var descr = new AggregatingStateDescriptor<string, TaskDescription, string>("name", new LastName());
        CreateRuntimeContext().GetAggregatingState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetSerializer());
    }

    [Fact]
    public void TestListStateInstantiation()
    {
        var descr = new ListStateDescriptor<TaskDescription>("name");
        CreateRuntimeContext().GetListState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetElementSerializer());
    }

    [Fact]
    public void TestListStateReturnsEmptyListByDefault()
    {
        using var testHarness = CreateKeyedTestHarness();

        IListState<string> state =
            testHarness.Operator.RuntimeContext.GetListState(new ListStateDescriptor<string>("name"));

        Assert.Empty(Assert.IsAssignableFrom<IEnumerable<string>>(state.Get()));
    }

    [Fact]
    public void TestMapStateInstantiation()
    {
        var descr = new MapStateDescriptor<string, TaskDescription>("name");
        CreateRuntimeContext().GetMapState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetValueSerializer());
    }

    [Fact]
    public void TestMapStateReturnsEmptyMapByDefault()
    {
        using var testHarness = CreateKeyedTestHarness();

        IMapState<int, string> state =
            testHarness.Operator.RuntimeContext.GetMapState(new MapStateDescriptor<int, string>("name"));

        Assert.Empty(Assert.IsAssignableFrom<IEnumerable<KeyValuePair<int, string>>>(state.Entries()));
    }

    [Fact]
    public void TestV2ValueStateInstantiation()
    {
        var descr =
            new V2.ValueStateDescriptor<TaskDescription>("name", TypeInformation.Of<TaskDescription>());
        CreateRuntimeContext().GetValueState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetSerializer());
    }

    [Fact]
    public void TestV2ListStateInstantiation()
    {
        var descr =
            new V2.ListStateDescriptor<TaskDescription>("name", TypeInformation.Of<TaskDescription>());
        CreateRuntimeContext().GetListState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetSerializer());
    }

    [Fact]
    public void TestV2MapStateInstantiation()
    {
        var descr = new V2.MapStateDescriptor<string, TaskDescription>(
            "name", TypeInformation.Of<string>(), TypeInformation.Of<TaskDescription>());
        CreateRuntimeContext().GetMapState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetSerializer());
    }

    [Fact]
    public void TestV2ReducingStateInstantiation()
    {
        var descr = new V2.ReducingStateDescriptor<TaskDescription>(
            "name", (first, _) => first, TypeInformation.Of<TaskDescription>());
        CreateRuntimeContext().GetReducingState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetSerializer());
    }

    [Fact]
    public void TestV2AggregatingStateInstantiation()
    {
        var descr = new V2.AggregatingStateDescriptor<string, TaskDescription, string>(
            "name", new LastName(), TypeInformation.Of<TaskDescription>());
        CreateRuntimeContext().GetAggregatingState(descr);

        Assert.Same(descr, _store.Descriptor);
        AssertConfigWasApplied(descr.GetSerializer());
    }

    /// <summary>Not in Java: what the context takes from the task and the operator.</summary>
    [Fact]
    public void TestProperties()
    {
        using var cancellation = new CancellationTokenSource();
        var environment = new TestEnvironment
        {
            ExternalResourceInfoProvider = new Gpus(),
            CancellationToken = cancellation.Token,
        };
        var operatorID = new OperatorID();
        var processingTimeService = new TestProcessingTimeService();
        StreamingRuntimeContext context =
            CreateRuntimeContext(environment, operatorID, processingTimeService);

        Assert.Equal(operatorID.ToString(), context.OperatorUniqueID);
        Assert.Same(processingTimeService, context.ProcessingTimeService);
        Assert.Same(environment.TaskManagerInfo, context.TaskManagerRuntimeInfo);
        Assert.Same(environment.JobConfiguration, context.JobConfiguration);
        Assert.Equal(environment.JobType, context.JobType);
        Assert.Equal(environment.JobID, context.GetJobInfo().JobId);
        Assert.Same(environment.TaskInfo, context.GetTaskInfo());
        Assert.Equal("gpu", Assert.Single(context.GetExternalResourceInfos("gpu")).GetProperty("name"));

        Assert.False(context.CancellationToken.IsCancellationRequested);
        cancellation.Cancel();
        Assert.True(context.CancellationToken.IsCancellationRequested);
    }

    private void AssertConfigWasApplied(TypeSerializer serializer)
    {
        TypeInformation<TaskDescription> type = TypeInformation.Of<TaskDescription>();
        Assert.Equal(type.CreateSerializer(_config.SerializerConfig), serializer);
        Assert.NotEqual(type.CreateSerializer(new SerializerConfigImpl()), serializer);
    }

    private StreamingRuntimeContext CreateRuntimeContext() =>
        CreateRuntimeContext(
            new TestEnvironment { ExecutionConfig = _config },
            new OperatorID(),
            new TestProcessingTimeService());

    private StreamingRuntimeContext CreateRuntimeContext(
        TestEnvironment environment,
        OperatorID operatorID,
        TestProcessingTimeService processingTimeService) =>
        new(
            environment,
            new Dictionary<string, IAccumulator>(),
            environment.MetricGroup.GetOrAddOperator(
                operatorID, "operator", new Dictionary<string, string>()),
            operatorID,
            processingTimeService,
            _store,
            environment.ExternalResourceInfoProvider);

    private static KeyedOneInputStreamOperatorTestHarness<int, int, int> CreateKeyedTestHarness()
    {
        var testHarness = new KeyedOneInputStreamOperatorTestHarness<int, int, int>(
            new StreamFilter<int>(new Everything()), value => value, BasicTypeInfo.IntTypeInfo);
        testHarness.Open();
        testHarness.Operator.SetCurrentKey(0);
        return testHarness;
    }

    public record TaskDescription
    {
        public string? Name { get; set; }
    }

    public record SpecialTask : TaskDescription
    {
        public int Number { get; set; }
    }

    private sealed class Everything : IFilterFunction<int>
    {
        public bool Filter(int value) => true;
    }

    private sealed class LastName : IAggregateFunction<string, TaskDescription, string>
    {
        public TaskDescription CreateAccumulator() => new();

        public TaskDescription Add(string value, TaskDescription accumulator) =>
            accumulator with { Name = value };

        public string GetResult(TaskDescription accumulator) => accumulator.Name ?? "";

        public TaskDescription Merge(TaskDescription a, TaskDescription b) => b;
    }

    private sealed class Gpus : IExternalResourceInfoProvider, IExternalResourceInfo
    {
        public IReadOnlyCollection<string> Keys => ["name"];

        public IReadOnlySet<IExternalResourceInfo> GetExternalResourceInfos(string resourceName) =>
            new HashSet<IExternalResourceInfo> { this };

        public string? GetProperty(string key) => key == "name" ? "gpu" : null;
    }

    /// <summary>Remembers the last descriptor.</summary>
    private sealed class RecordingKeyedStateStore : IKeyedStateStore
    {
        public object? Descriptor { get; private set; }

        public IValueState<T> GetState<T>(ValueStateDescriptor<T> stateProperties) =>
            Remember<IValueState<T>>(stateProperties);

        public IListState<T> GetListState<T>(ListStateDescriptor<T> stateProperties) =>
            Remember<IListState<T>>(stateProperties);

        public IReducingState<T> GetReducingState<T>(ReducingStateDescriptor<T> stateProperties) =>
            Remember<IReducingState<T>>(stateProperties);

        public IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
            AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
            Remember<IAggregatingState<TIn, TOut>>(stateProperties);

        public IMapState<TKey, TValue> GetMapState<TKey, TValue>(
            MapStateDescriptor<TKey, TValue> stateProperties)
            where TKey : notnull =>
            Remember<IMapState<TKey, TValue>>(stateProperties);

        public V2.IValueState<T> GetValueState<T>(V2.ValueStateDescriptor<T> stateProperties) =>
            Remember<V2.IValueState<T>>(stateProperties);

        public V2.IListState<T> GetListState<T>(V2.ListStateDescriptor<T> stateProperties) =>
            Remember<V2.IListState<T>>(stateProperties);

        public V2.IMapState<TKey, TValue> GetMapState<TKey, TValue>(
            V2.MapStateDescriptor<TKey, TValue> stateProperties)
            where TKey : notnull =>
            Remember<V2.IMapState<TKey, TValue>>(stateProperties);

        public V2.IReducingState<T> GetReducingState<T>(V2.ReducingStateDescriptor<T> stateProperties) =>
            Remember<V2.IReducingState<T>>(stateProperties);

        public V2.IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
            V2.AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
            Remember<V2.IAggregatingState<TIn, TOut>>(stateProperties);

        public string GetBackendTypeIdentifier() => "recording";

        private TState Remember<TState>(object descriptor)
            where TState : class
        {
            Descriptor = descriptor;
            return null!;
        }
    }
}
