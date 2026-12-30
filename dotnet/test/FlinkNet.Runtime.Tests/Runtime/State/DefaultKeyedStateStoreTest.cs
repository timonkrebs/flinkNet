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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Hashmap;
using FlinkNet.Runtime.State.Storage;
using FlinkNet.Util;
using Xunit;
using V2 = FlinkNet.Api.Common.State.V2;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>
/// Tests for <see cref="DefaultKeyedStateStore"/>.
///
/// <para>PORT NOTE: in Java, only <c>StreamingRuntimeContextTest</c> tests this class, together with the
/// context of a function, which follows with the operators.</para>
/// </summary>
public class DefaultKeyedStateStoreTest : AbstractStateBackendTest
{
    private readonly ICheckpointableKeyedStateBackend<string> _backend;
    private readonly DefaultKeyedStateStore _store;

    public DefaultKeyedStateStoreTest()
    {
        _backend = CreateKeyedBackend(StringSerializer.Instance);
        _backend.SetCurrentKey("key");
        _store = new DefaultKeyedStateStore(_backend, new SerializerFactory(ExecutionConfig));
    }

    protected override IStateBackend GetStateBackend() => new HashMapStateBackend();

    protected override ICheckpointStorage GetCheckpointStorage() => new JobManagerCheckpointStorage();

    /// <summary>The descriptors only contain types, so the store has to create the serializers.</summary>
    [Fact]
    public void TestAllKindsOfState()
    {
        IValueState<string> value = _store.GetState(new ValueStateDescriptor<string>("value"));
        Assert.Null(value.Value());
        value.Update("a");
        Assert.Equal("a", value.Value());

        IReducingState<int> reducing =
            _store.GetReducingState(new ReducingStateDescriptor<int>("reducing", new Sum()));
        reducing.Add(1);
        reducing.Add(2);
        Assert.Equal(3, reducing.Get());

        IAggregatingState<int, string> aggregating = _store.GetAggregatingState(
            new AggregatingStateDescriptor<int, long, string>("aggregating", new SumAsText()));
        aggregating.Add(1);
        aggregating.Add(2);
        Assert.Equal("3", aggregating.Get());

        IMapState<string, int> map = _store.GetMapState(new MapStateDescriptor<string, int>("map"));
        Assert.True(map.IsEmpty());
        Assert.Empty(map.Entries());
        map.Put("a", 1);
        Assert.Equal(1, map.Get("a"));

        // each key has its own state
        _backend.SetCurrentKey("other key");
        Assert.Null(value.Value());
        Assert.True(map.IsEmpty());
        Assert.Equal("hashmap", _store.GetBackendTypeIdentifier());
    }

    /// <summary>Unlike the backend itself, the store returns an empty list instead of null.</summary>
    [Fact]
    public void TestListStateReturnsEmptyListByDefault()
    {
        IListState<string> state = _store.GetListState(new ListStateDescriptor<string>("list"));
        Assert.Empty(Assert.IsAssignableFrom<IEnumerable<string>>(state.Get()));
        state.Add("a");
        state.AddAll(["b", "c"]);
        Assert.Equal(["a", "b", "c"], state.Get());
        state.Update(["d"]);
        Assert.Equal(["d"], state.Get());
        state.Clear();
        Assert.Empty(state.Get()!);
        Assert.Equal(0, NumEntries(_backend));
    }

    /// <summary>The context of a function decides how serializers are created.</summary>
    [Fact]
    public void TestSerializerFactoryIsUsed()
    {
        var factory = new SerializerFactory(ExecutionConfig);
        var store = new DefaultKeyedStateStore(_backend, factory);
        store.GetState(new ValueStateDescriptor<string>("value"));
        store.GetListState(new ListStateDescriptor<int>("list"));
        store.GetMapState(new MapStateDescriptor<long, double>("map"));
        Assert.Equal(
            [typeof(string), typeof(IList<int>), typeof(IDictionary<long, double>)], factory.CreatedTypes);

        // a serializer of the descriptor is used as it is
        store.GetState(new ValueStateDescriptor<string>("other", StringSerializer.Instance));
        Assert.Equal(3, factory.CreatedTypes.Count);
    }

    [Fact]
    public void TestErrors()
    {
        Assert.Throws<ArgumentNullException>(() => _store.GetState<int>(null!));
        Assert.Throws<ArgumentNullException>(
            () => new DefaultKeyedStateStore(null!, new SerializerFactory(ExecutionConfig)));
        Assert.Throws<ArgumentNullException>(() => new DefaultKeyedStateStore(_backend, null!));

        // the name belongs to a state of another type
        _store.GetState(new ValueStateDescriptor<string>("state"));
        FlinkRuntimeException exception = Assert.Throws<FlinkRuntimeException>(
            () => _store.GetListState(new ListStateDescriptor<string>("state")));
        Assert.Equal("Error while getting state", exception.Message);
        Assert.NotNull(exception.InnerException);
    }

    [Fact]
    public void TestAsynchronousStateIsNotSupported()
    {
        Assert.Throws<NotSupportedException>(
            () => _store.GetValueState(new V2.ValueStateDescriptor<int>("v")));
        Assert.Throws<NotSupportedException>(() => _store.GetListState(new V2.ListStateDescriptor<int>("l")));
        Assert.Throws<NotSupportedException>(
            () => _store.GetMapState(new V2.MapStateDescriptor<int, int>("m")));
        Assert.Throws<NotSupportedException>(
            () => _store.GetReducingState(new V2.ReducingStateDescriptor<int>("r", new Sum())));
        Assert.Throws<NotSupportedException>(
            () => _store.GetAggregatingState(
                new V2.AggregatingStateDescriptor<int, long, string>("a", new SumAsText())));
    }

    private sealed class SerializerFactory(ExecutionConfig config) : ISerializerFactory
    {
        public List<Type> CreatedTypes { get; } = [];

        public TypeSerializer<T> CreateSerializer<T>(TypeInformation<T> typeInformation)
        {
            CreatedTypes.Add(typeof(T));
            return typeInformation.CreateSerializer(config.SerializerConfig);
        }
    }

    private sealed class Sum : IReduceFunction<int>
    {
        public int Reduce(int value1, int value2) => value1 + value2;
    }

    private sealed class SumAsText : IAggregateFunction<int, long, string>
    {
        public long CreateAccumulator() => 0;

        public long Add(int value, long accumulator) => accumulator + value;

        public string GetResult(long accumulator) => accumulator.ToString("D");

        public long Merge(long a, long b) => a + b;
    }
}
