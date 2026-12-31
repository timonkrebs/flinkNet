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
using FlinkNet.Api.Common.State;
using FlinkNet.Runtime.State;

namespace FlinkNet.Streaming.Api.Operators.Co;

/// <summary>
/// The broadcast states that an operator offers to its function.
///
/// <para>PORT NOTE: Java repeats this code in the contexts of both operators for broadcast state.</para>
/// </summary>
internal sealed class BroadcastStates
{
    private readonly ExecutionConfig _config;

    private readonly Dictionary<StateDescriptor, object> _states;

    /// <summary>The descriptor and the state that the function has used last. It asks for its state with each
    /// element, and mostly has only one.</summary>
    private (StateDescriptor? Descriptor, object? State) _last;

    /// <param name="descriptors">The descriptors of the states.</param>
    /// <param name="backend">Creates the states.</param>
    /// <param name="config">Creates the serializers of descriptors that only contain a type.</param>
    public BroadcastStates(
        IReadOnlyList<IMapStateDescriptor> descriptors, IOperatorStateBackend backend, ExecutionConfig config)
    {
        _config = config;
        _states = new Dictionary<StateDescriptor, object>(descriptors.Count);
        var creator = new Creator(backend);
        foreach (IMapStateDescriptor descriptor in descriptors)
        {
            _states[(StateDescriptor)descriptor] = descriptor.Accept(creator);
        }
    }

    /// <summary>Returns the state with the given descriptor.</summary>
    /// <exception cref="ArgumentException">If the operator doesn't have such a state.</exception>
    public IBroadcastState<TKey, TValue> Get<TKey, TValue>(MapStateDescriptor<TKey, TValue> stateDescriptor)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(stateDescriptor);
        if (!ReferenceEquals(stateDescriptor, _last.Descriptor))
        {
            stateDescriptor.InitializeSerializerUnlessSet(_config);
            _last = _states.TryGetValue(stateDescriptor, out object? state)
                ? (stateDescriptor, state)
                : throw new ArgumentException(
                    "The requested state does not exist. Check for typos in your state descriptor, or "
                        + "specify the state descriptor in the DataStream.Broadcast(...) call if you forgot "
                        + "to register it.",
                    nameof(stateDescriptor));
        }
        return (IBroadcastState<TKey, TValue>)_last.State!;
    }

    /// <summary>Creates the state of a descriptor whose types are only known at run time.</summary>
    private sealed class Creator(IOperatorStateBackend backend) : IStateDescriptorVisitor<object>
    {
        public object VisitMap<TKey, TValue>(MapStateDescriptor<TKey, TValue> descriptor)
            where TKey : notnull =>
            backend.GetBroadcastState(descriptor);

        public object VisitValue<T>(ValueStateDescriptor<T> descriptor) =>
            throw NewNoMapException(descriptor);

        public object VisitList<T>(ListStateDescriptor<T> descriptor) =>
            throw NewNoMapException(descriptor);

        public object VisitReducing<T>(ReducingStateDescriptor<T> descriptor) =>
            throw NewNoMapException(descriptor);

        public object VisitAggregating<TIn, TAcc, TOut>(
            AggregatingStateDescriptor<TIn, TAcc, TOut> descriptor) =>
            throw NewNoMapException(descriptor);

        public object VisitOther(StateDescriptor descriptor) => throw NewNoMapException(descriptor);

        private static InvalidOperationException NewNoMapException(StateDescriptor descriptor) =>
            new($"The descriptor of a broadcast state has to be a map: {descriptor}");
    }
}
