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

using FlinkNet.Annotations;
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Internal;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>A <see cref="IStreamOperator"/> for executing an <see cref="IReduceFunction{T}"/> on a
/// <c>KeyedStream</c> in a <see cref="RuntimeExecutionMode.Batch"/> mode.</summary>
/// <param name="reducer">The function.</param>
/// <param name="serializer">Writes the current value of each key.</param>
/// <typeparam name="T">The type of the values.</typeparam>
/// <typeparam name="TKey">The type of the keys.</typeparam>
[Internal]
public class BatchGroupedReduceOperator<T, TKey>(IReduceFunction<T> reducer, TypeSerializer<T> serializer)
    : AbstractUdfStreamOperator<T, IReduceFunction<T>>(reducer),
        IOneInputStreamOperator<T, T>,
        ITriggerable<TKey, VoidNamespace>
{
    private const string StateName = "_op_state";

    [NonSerialized]
    private IInternalValueState<T> _values = null!;

    [NonSerialized]
    private IInternalTimerService<VoidNamespace> _timerService = null!;

    public override void Open()
    {
        base.Open();
        _values = (IInternalValueState<T>)GetPartitionedState(
            new ValueStateDescriptor<T>(StateName, serializer));
        _timerService = GetInternalTimerService("end-key-timers", new VoidNamespaceSerializer(), this);
    }

    public void ProcessElement(StreamRecord<T> element)
    {
        T value = element.Value;
        if (_values.TryGetValue(out T? currentValue))
        {
            value = UserFunction.Reduce(currentValue, value);
        }
        else
        {
            // register a timer for emitting the result at the end when this is the
            // first input for this key
            _timerService.RegisterEventTimeTimer(VoidNamespace.Instance, long.MaxValue);
        }

        _values.Update(value);
    }

    public void OnEventTime(IInternalTimer<TKey, VoidNamespace> timer)
    {
        if (_values.TryGetValue(out T? currentValue))
        {
            Output.Collect(new StreamRecord<T>(currentValue, long.MaxValue));
        }
    }

    public void OnProcessingTime(IInternalTimer<TKey, VoidNamespace> timer)
    {
    }
}
