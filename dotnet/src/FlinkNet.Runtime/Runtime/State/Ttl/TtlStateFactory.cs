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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>This state factory wraps state objects, produced by backends, with TTL logic.</summary>
internal static class TtlStateFactory
{
    /// <summary>Creates state, which expires if this is configured in its descriptor.</summary>
    /// <param name="namespaceSerializer">the serializer for the state namespace.</param>
    /// <param name="stateDesc">the descriptor of the state.</param>
    /// <param name="stateBackend">the backend that keeps the state.</param>
    /// <param name="timeProvider">the current time.</param>
    public static IInternalKvState<TKey, TNamespace, TValue>
        CreateStateAndWrapWithTtlIfEnabled<TKey, TNamespace, TState, TValue>(
            TypeSerializer<TNamespace> namespaceSerializer,
            StateDescriptor<TState, TValue> stateDesc,
            IKeyedStateBackend<TKey> stateBackend,
            ITtlTimeProvider timeProvider)
        where TState : IState
    {
        ArgumentNullException.ThrowIfNull(namespaceSerializer);
        ArgumentNullException.ThrowIfNull(stateDesc);
        ArgumentNullException.ThrowIfNull(stateBackend);
        ArgumentNullException.ThrowIfNull(timeProvider);
        if (!stateDesc.TtlConfig.IsEnabled)
        {
            return stateBackend.CreateOrUpdateInternalState(namespaceSerializer, stateDesc);
        }
        var factory =
            new Factory<TKey, TNamespace>(
                namespaceSerializer, stateDesc.TtlConfig, stateBackend, timeProvider);
        return (IInternalKvState<TKey, TNamespace, TValue>)stateDesc.Accept(factory);
    }

    private sealed class Factory<TKey, TNamespace>(
        TypeSerializer<TNamespace> namespaceSerializer,
        StateTtlConfig ttlConfig,
        IKeyedStateBackend<TKey> stateBackend,
        ITtlTimeProvider timeProvider) : IStateDescriptorVisitor<IState>
    {
        public IState VisitValue<T>(ValueStateDescriptor<T> descriptor)
        {
            TypeSerializer<T> serializer = descriptor.GetSerializer();
            var ttlDescriptor = new ValueStateDescriptor<TtlValue<T>>(
                descriptor.Name, AddTimestamp(serializer));
            return WithCleanup(new TtlValueState<TKey, TNamespace, T>(
                (IInternalValueState<TKey, TNamespace, TtlValue<T>>)CreateOriginalState(
                    ttlDescriptor, NewSnapshotTransformFactory<T>()),
                serializer,
                ttlConfig,
                timeProvider));
        }

        public IState VisitList<T>(ListStateDescriptor<T> descriptor)
        {
            var ttlDescriptor =
                new ListStateDescriptor<TtlValue<T>>(
                    descriptor.Name, AddTimestamp(descriptor.GetElementSerializer()));
            return WithCleanup(new TtlListState<TKey, TNamespace, T>(
                (IInternalListState<TKey, TNamespace, TtlValue<T>>)CreateOriginalState(
                    ttlDescriptor, NewSnapshotTransformFactory<T>()),
                descriptor.GetSerializer(),
                ttlConfig,
                timeProvider));
        }

        public IState VisitMap<TUserKey, TUserValue>(MapStateDescriptor<TUserKey, TUserValue> descriptor)
            where TUserKey : notnull
        {
            var ttlDescriptor = new MapStateDescriptor<TUserKey, TtlValue<TUserValue>>(
                descriptor.Name, descriptor.GetKeySerializer(), AddTimestamp(
                    descriptor.GetValueSerializer()));
            return WithCleanup(new TtlMapState<TKey, TNamespace, TUserKey, TUserValue>(
                (IInternalMapState<TKey, TNamespace, TUserKey, TtlValue<TUserValue>>)CreateOriginalState(
                    ttlDescriptor, NewSnapshotTransformFactory<TUserValue>()),
                descriptor.GetSerializer(),
                ttlConfig,
                timeProvider));
        }

        public IState VisitReducing<T>(ReducingStateDescriptor<T> descriptor)
        {
            TypeSerializer<T> serializer = descriptor.GetSerializer();
            var ttlDescriptor = new ReducingStateDescriptor<TtlValue<T>>(
                descriptor.Name,
                new TtlReduceFunction<T>(descriptor.ReduceFunction, ttlConfig, timeProvider),
                AddTimestamp(serializer));
            return WithCleanup(new TtlReducingState<TKey, TNamespace, T>(
                (IInternalReducingState<TKey, TNamespace, TtlValue<T>>)CreateOriginalState(
                    ttlDescriptor, NewSnapshotTransformFactory<T>()),
                serializer,
                ttlConfig,
                timeProvider));
        }

        public IState VisitAggregating<TIn, TAcc, TOut>(
            AggregatingStateDescriptor<TIn, TAcc, TOut> descriptor)
        {
            TypeSerializer<TAcc> serializer = descriptor.GetSerializer();
            var ttlDescriptor = new AggregatingStateDescriptor<TIn, TtlValue<TAcc>, TOut>(
                descriptor.Name,
                new TtlAggregateFunction<TIn, TAcc, TOut>(
                    descriptor.AggregateFunction, ttlConfig, timeProvider),
                AddTimestamp(serializer));
            return WithCleanup(new TtlAggregatingState<TKey, TNamespace, TIn, TAcc, TOut>(
                (IInternalAggregatingState<TKey, TNamespace, TIn, TtlValue<TAcc>, TOut>)CreateOriginalState(
                    ttlDescriptor, NewSnapshotTransformFactory<TAcc>()),
                descriptor.AggregateFunction,
                serializer,
                ttlConfig,
                timeProvider));
        }

        public IState VisitOther(StateDescriptor descriptor) =>
            throw new FlinkRuntimeException(
                $"State type: {descriptor.Type} is not supported by {typeof(TtlStateFactory)}");

        private static TtlSerializer<T> AddTimestamp<T>(TypeSerializer<T> serializer) =>
            new(LongSerializer.Instance, serializer);

        /// <summary>Creates the state with timestamps.</summary>
        private IInternalKvState<TKey, TNamespace, TTtlValue> CreateOriginalState<TState, TTtlValue>(
            StateDescriptor<TState, TTtlValue> ttlDescriptor,
            IStateSnapshotTransformFactory? snapshotTransformFactory)
            where TState : IState
        {
            // also used by RocksDB backend for TTL compaction filter config
            ttlDescriptor.EnableTimeToLive(ttlConfig);
            return stateBackend.CreateOrUpdateInternalState(
                namespaceSerializer, ttlDescriptor, snapshotTransformFactory);
        }

        /// <summary>Creates what leaves out expired values, elements of a list, or values of a map in a
        /// snapshot. Returns null if this is not configured.</summary>
        private TtlStateSnapshotTransformer<T>.Factory? NewSnapshotTransformFactory<T>() =>
            ttlConfig.GetCleanupStrategies().InFullSnapshot
                ? new(timeProvider, TtlUtils.GetMilliseconds(ttlConfig.TimeToLive))
                : null;

        /// <summary>Also cleans up some state for each record, if this is configured.</summary>
        private AbstractTtlState<TKey, TNamespace, TValue, TTtlValue, TOriginal>
            WithCleanup<TValue, TTtlValue, TOriginal>(
                AbstractTtlState<TKey, TNamespace, TValue, TTtlValue, TOriginal> state)
            where TOriginal : IInternalKvState<TKey, TNamespace, TTtlValue>
        {
            if (state.IncrementalCleanup is not null
                && ttlConfig.GetCleanupStrategies().IncrementalCleanupStrategy!.RunCleanupForEveryRecord)
            {
                stateBackend.RegisterKeySelectionListener(state.IncrementalCleanup);
            }
            return state;
        }
    }
}
