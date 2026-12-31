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
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators.Co;

/// <summary>A <see cref="IStreamOperator"/> for executing keyed
/// <see cref="KeyedCoProcessFunction{TKey, TIn1, TIn2, TOut}"/>.</summary>
[Internal]
public class KeyedCoProcessOperator<TKey, TIn1, TIn2, TOut>
    : AbstractUdfStreamOperator<TOut, KeyedCoProcessFunction<TKey, TIn1, TIn2, TOut>>,
        ITwoInputStreamOperator<TIn1, TIn2, TOut>,
        ITriggerable<TKey, VoidNamespace>
{
    [NonSerialized]
    private ProcessedElement _element = null!;

    [NonSerialized]
    private ContextImpl _context = null!;

    [NonSerialized]
    private FiringTimer<TKey> _timer = null!;

    [NonSerialized]
    private OnTimerContextImpl _onTimerContext = null!;

    public KeyedCoProcessOperator(KeyedCoProcessFunction<TKey, TIn1, TIn2, TOut> keyedCoProcessFunction)
        : this(keyedCoProcessFunction, OutputAdjustment.NoAdjustment<TOut>())
    {
    }

    public KeyedCoProcessOperator(
        KeyedCoProcessFunction<TKey, TIn1, TIn2, TOut> keyedCoProcessFunction,
        IOutputAdjustment<TOut> outputAdjustment)
        : base(null, keyedCoProcessFunction, outputAdjustment)
    {
    }

    [field: NonSerialized]
    protected TimestampedCollector<TOut> Collector { get; private set; } = null!;

    public override void Open()
    {
        base.Open();
        Collector = new TimestampedCollector<TOut>(Output);

        IInternalTimerService<VoidNamespace> internalTimerService =
            GetInternalTimerService("user-timers", VoidNamespaceSerializer.Instance, this);

        var timerService = new SimpleTimerService(internalTimerService);

        _element = new ProcessedElement(Output);
        _context = new ContextImpl(_element, timerService, GetKeyedStateBackend<TKey>()!);
        _timer = new FiringTimer<TKey>(Output);
        _onTimerContext = new OnTimerContextImpl(_timer, timerService);
    }

    public void ProcessElement1(StreamRecord<TIn1> element)
    {
        Collector.SetTimestamp(element);
        _element.Current = element;
        UserFunction.ProcessElement1(element.Value, _context, Collector);
        _element.Current = null;
    }

    public void ProcessElement2(StreamRecord<TIn2> element)
    {
        Collector.SetTimestamp(element);
        _element.Current = element;
        UserFunction.ProcessElement2(element.Value, _context, Collector);
        _element.Current = null;
    }

    public void OnEventTime(IInternalTimer<TKey, VoidNamespace> timer)
    {
        Collector.SetAbsoluteTimestamp(timer.Timestamp);
        InvokeUserFunction(TimeDomain.EventTime, timer);
    }

    public void OnProcessingTime(IInternalTimer<TKey, VoidNamespace> timer)
    {
        Collector.EraseTimestamp();
        InvokeUserFunction(TimeDomain.ProcessingTime, timer);
    }

    private void InvokeUserFunction(TimeDomain timeDomain, IInternalTimer<TKey, VoidNamespace> timer)
    {
        _timer.Set(timer, timeDomain);
        UserFunction.OnTimer(timer.Timestamp, _onTimerContext, Collector);
        _timer.Clear();
    }

    private sealed class ContextImpl(
        ProcessedElement element, ITimerService timerService, IKeyContext<TKey> keyContext)
        : KeyedCoProcessFunction<TKey, TIn1, TIn2, TOut>.Context
    {
        public override long? Timestamp => element.Timestamp;

        public override ITimerService TimerService => timerService;

        public override TKey CurrentKey => keyContext.CurrentKey!;

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            element.Output(outputTag, value);
    }

    private sealed class OnTimerContextImpl(FiringTimer<TKey> timer, ITimerService timerService)
        : KeyedCoProcessFunction<TKey, TIn1, TIn2, TOut>.OnTimerContext
    {
        public override long? Timestamp => timer.Timestamp;

        public override ITimerService TimerService => timerService;

        public override TimeDomain TimeDomain => timer.TimeDomain;

        public override TKey CurrentKey => timer.Key;

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            timer.Output(outputTag, value);
    }
}
