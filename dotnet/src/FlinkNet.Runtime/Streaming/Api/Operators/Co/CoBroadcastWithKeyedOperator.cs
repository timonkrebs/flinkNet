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
using FlinkNet.Api.Common.State;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators.Co;

/// <summary>A <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/> for executing
/// <see cref="KeyedBroadcastProcessFunction{TKey, TIn1, TIn2, TOut}"/>s.</summary>
/// <typeparam name="TKey">The key type of the input keyed stream.</typeparam>
/// <typeparam name="TIn1">The input type of the keyed (non-broadcast) side.</typeparam>
/// <typeparam name="TIn2">The input type of the broadcast side.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
[Internal]
public class CoBroadcastWithKeyedOperator<TKey, TIn1, TIn2, TOut>
    : AbstractUdfStreamOperator<TOut, KeyedBroadcastProcessFunction<TKey, TIn1, TIn2, TOut>>,
        ITwoInputStreamOperator<TIn1, TIn2, TOut>,
        ITriggerable<TKey, VoidNamespace>
{
    private readonly IReadOnlyList<IMapStateDescriptor> _broadcastStateDescriptors;

    [NonSerialized]
    private TimestampedCollector<TOut> _collector = null!;

    [NonSerialized]
    private ProcessedElement _element = null!;

    [NonSerialized]
    private FiringTimer<TKey> _timer = null!;

    [NonSerialized]
    private ReadWriteContextImpl _rwContext = null!;

    [NonSerialized]
    private ReadOnlyContextImpl _rContext = null!;

    [NonSerialized]
    private OnTimerContextImpl _onTimerContext = null!;

    public CoBroadcastWithKeyedOperator(
        KeyedBroadcastProcessFunction<TKey, TIn1, TIn2, TOut> function,
        IReadOnlyList<IMapStateDescriptor> broadcastStateDescriptors)
        : base(function)
    {
        ArgumentNullException.ThrowIfNull(broadcastStateDescriptors);
        _broadcastStateDescriptors = broadcastStateDescriptors;
    }

    public override void Open()
    {
        base.Open();

        IInternalTimerService<VoidNamespace> internalTimerService =
            GetInternalTimerService("user-timers", VoidNamespaceSerializer.Instance, this);

        var timerService = new SimpleTimerService(internalTimerService);

        _collector = new TimestampedCollector<TOut>(Output);
        _element = new ProcessedElement(Output);
        _timer = new FiringTimer<TKey>(Output);

        IKeyedStateBackend<TKey> keyedStateBackend = GetKeyedStateBackend<TKey>()!;
        var broadcastStates =
            new BroadcastStates(_broadcastStateDescriptors, OperatorStateBackend, ExecutionConfig);
        _rwContext = new ReadWriteContextImpl(_element, timerService, broadcastStates, keyedStateBackend);
        _rContext = new ReadOnlyContextImpl(_element, timerService, broadcastStates, keyedStateBackend);
        _onTimerContext = new OnTimerContextImpl(_timer, timerService, broadcastStates);
    }

    public void ProcessElement1(StreamRecord<TIn1> element)
    {
        _collector.SetTimestamp(element);
        _element.Current = element;
        UserFunction.ProcessElement(element.Value, _rContext, _collector);
        _element.Current = null;
    }

    public void ProcessElement2(StreamRecord<TIn2> element)
    {
        _collector.SetTimestamp(element);
        _element.Current = element;
        UserFunction.ProcessBroadcastElement(element.Value, _rwContext, _collector);
        _element.Current = null;
    }

    public void OnEventTime(IInternalTimer<TKey, VoidNamespace> timer)
    {
        _collector.SetAbsoluteTimestamp(timer.Timestamp);
        InvokeUserFunction(TimeDomain.EventTime, timer);
    }

    public void OnProcessingTime(IInternalTimer<TKey, VoidNamespace> timer)
    {
        _collector.EraseTimestamp();
        InvokeUserFunction(TimeDomain.ProcessingTime, timer);
    }

    private void InvokeUserFunction(TimeDomain timeDomain, IInternalTimer<TKey, VoidNamespace> timer)
    {
        _timer.Set(timer, timeDomain);
        UserFunction.OnTimer(timer.Timestamp, _onTimerContext, _collector);
        _timer.Clear();
    }

    private sealed class ReadWriteContextImpl(
        ProcessedElement element,
        ITimerService timerService,
        BroadcastStates broadcastStates,
        IKeyedStateBackend<TKey> keyedStateBackend)
        : KeyedBroadcastProcessFunction<TKey, TIn1, TIn2, TOut>.Context
    {
        public override long? Timestamp => element.Timestamp;

        public override IBroadcastState<TStateKey, TValue> GetBroadcastState<TStateKey, TValue>(
            MapStateDescriptor<TStateKey, TValue> stateDescriptor) =>
            broadcastStates.Get(stateDescriptor);

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            element.Output(outputTag, value);

        public override long CurrentProcessingTime() => timerService.CurrentProcessingTime();

        public override long CurrentWatermark() => timerService.CurrentWatermark();

        public override void ApplyToKeyedState<TState, TValue>(
            StateDescriptor<TState, TValue> stateDescriptor, IKeyedStateFunction<TKey, TState> function)
        {
            ArgumentNullException.ThrowIfNull(stateDescriptor);
            ArgumentNullException.ThrowIfNull(function);
            keyedStateBackend.ApplyToAllKeys(
                VoidNamespace.Instance, VoidNamespaceSerializer.Instance, stateDescriptor, function);
        }
    }

    private sealed class ReadOnlyContextImpl(
        ProcessedElement element,
        ITimerService timerService,
        BroadcastStates broadcastStates,
        IKeyContext<TKey> keyContext)
        : KeyedBroadcastProcessFunction<TKey, TIn1, TIn2, TOut>.ReadOnlyContext
    {
        public override long? Timestamp => element.Timestamp;

        public override ITimerService TimerService => timerService;

        public override TKey CurrentKey => keyContext.CurrentKey!;

        public override long CurrentProcessingTime() => timerService.CurrentProcessingTime();

        public override long CurrentWatermark() => timerService.CurrentWatermark();

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            element.Output(outputTag, value);

        public override IReadOnlyBroadcastState<TStateKey, TValue> GetBroadcastState<TStateKey, TValue>(
            MapStateDescriptor<TStateKey, TValue> stateDescriptor) =>
            broadcastStates.Get(stateDescriptor);
    }

    private sealed class OnTimerContextImpl(
        FiringTimer<TKey> timer, ITimerService timerService, BroadcastStates broadcastStates)
        : KeyedBroadcastProcessFunction<TKey, TIn1, TIn2, TOut>.OnTimerContext
    {
        public override long? Timestamp => timer.Timestamp;

        public override TimeDomain TimeDomain => timer.TimeDomain;

        public override TKey CurrentKey => timer.Key;

        public override ITimerService TimerService => timerService;

        public override long CurrentProcessingTime() => timerService.CurrentProcessingTime();

        public override long CurrentWatermark() => timerService.CurrentWatermark();

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            timer.Output(outputTag, value);

        public override IReadOnlyBroadcastState<TStateKey, TValue> GetBroadcastState<TStateKey, TValue>(
            MapStateDescriptor<TStateKey, TValue> stateDescriptor) =>
            broadcastStates.Get(stateDescriptor);
    }
}
