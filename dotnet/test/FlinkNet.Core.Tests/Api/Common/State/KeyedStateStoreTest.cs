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
using Xunit;
using StateV2 = FlinkNet.Api.Common.State.V2;

namespace FlinkNet.Tests.Api.Common.State;

public class KeyedStateStoreTest
{
    /// <summary>For the second generation, <c>GetState</c> is another name of
    /// <c>GetValueState</c>.</summary>
    [Fact]
    public void TestGetState()
    {
        var store = new TestKeyedStateStore();
        var descriptor = new StateV2.ValueStateDescriptor<int>("testName");

        ((IKeyedStateStore)store).GetState(descriptor);

        Assert.Same(descriptor, store.Descriptor);
    }

    private sealed class TestKeyedStateStore : IKeyedStateStore
    {
        public object? Descriptor { get; private set; }

        public StateV2.IValueState<T> GetValueState<T>(StateV2.ValueStateDescriptor<T> stateProperties)
        {
            Descriptor = stateProperties;
            return null!;
        }

        public IValueState<T> GetState<T>(ValueStateDescriptor<T> stateProperties) =>
            throw new NotSupportedException();

        public IListState<T> GetListState<T>(ListStateDescriptor<T> stateProperties) =>
            throw new NotSupportedException();

        public IReducingState<T> GetReducingState<T>(ReducingStateDescriptor<T> stateProperties) =>
            throw new NotSupportedException();

        public IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
            AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
            throw new NotSupportedException();

        public IMapState<TKey, TValue> GetMapState<TKey, TValue>(
            MapStateDescriptor<TKey, TValue> stateProperties)
            where TKey : notnull =>
            throw new NotSupportedException();

        public StateV2.IListState<T> GetListState<T>(StateV2.ListStateDescriptor<T> stateProperties) =>
            throw new NotSupportedException();

        public StateV2.IMapState<TKey, TValue> GetMapState<TKey, TValue>(
            StateV2.MapStateDescriptor<TKey, TValue> stateProperties)
            where TKey : notnull =>
            throw new NotSupportedException();

        public StateV2.IReducingState<T> GetReducingState<T>(
            StateV2.ReducingStateDescriptor<T> stateProperties) =>
            throw new NotSupportedException();

        public StateV2.IAggregatingState<TIn, TOut> GetAggregatingState<TIn, TAcc, TOut>(
            StateV2.AggregatingStateDescriptor<TIn, TAcc, TOut> stateProperties) =>
            throw new NotSupportedException();

        public string GetBackendTypeIdentifier() => throw new NotSupportedException();
    }
}
