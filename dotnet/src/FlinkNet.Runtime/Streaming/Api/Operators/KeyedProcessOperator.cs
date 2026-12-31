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
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>A <see cref="IStreamOperator"/> for executing
/// <see cref="KeyedProcessFunction{TKey, TIn, TOut}"/>s.</summary>
[Internal]
public class KeyedProcessOperator<TKey, TIn, TOut>(KeyedProcessFunction<TKey, TIn, TOut> function)
    : AbstractUdfStreamOperator<TOut, KeyedProcessFunction<TKey, TIn, TOut>>(function),
        IOneInputStreamOperator<TIn, TOut>,
        ITriggerable<TKey, VoidNamespace>
{
    [NonSerialized]
    private TimestampedCollector<TOut> _collector = null!;

    [NonSerialized]
    private ProcessedElement _element = null!;

    [NonSerialized]
    private ContextImpl _context = null!;

    [NonSerialized]
    private FiringTimer<TKey> _timer = null!;

    [NonSerialized]
    private OnTimerContextImpl _onTimerContext = null!;

    public override void Open()
    {
        base.Open();
        _collector = new TimestampedCollector<TOut>(Output);

        IInternalTimerService<VoidNamespace> internalTimerService =
            GetInternalTimerService("user-timers", VoidNamespaceSerializer.Instance, this);

        var timerService = new SimpleTimerService(internalTimerService);

        _element = new ProcessedElement(Output);
        _context = new ContextImpl(_element, timerService, GetKeyedStateBackend<TKey>()!);
        _timer = new FiringTimer<TKey>(Output);
        _onTimerContext = new OnTimerContextImpl(_timer, timerService);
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

    public void ProcessElement(StreamRecord<TIn> element)
    {
        _collector.SetTimestamp(element);
        _element.Current = element;
        UserFunction.ProcessElement(element.Value, _context, _collector);
        _element.Current = null;
    }

    private void InvokeUserFunction(TimeDomain timeDomain, IInternalTimer<TKey, VoidNamespace> timer)
    {
        _timer.Set(timer, timeDomain);
        UserFunction.OnTimer(timer.Timestamp, _onTimerContext, _collector);
        _timer.Clear();
    }

    private sealed class ContextImpl(
        ProcessedElement element, ITimerService timerService, IKeyContext<TKey> keyContext)
        : KeyedProcessFunction<TKey, TIn, TOut>.Context
    {
        public override long? Timestamp => element.Timestamp;

        public override ITimerService TimerService => timerService;

        public override TKey CurrentKey => keyContext.CurrentKey!;

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            element.Output(outputTag, value);
    }

    private sealed class OnTimerContextImpl(FiringTimer<TKey> timer, ITimerService timerService)
        : KeyedProcessFunction<TKey, TIn, TOut>.OnTimerContext
    {
        public override long? Timestamp => timer.Timestamp;

        public override ITimerService TimerService => timerService;

        public override TimeDomain TimeDomain => timer.TimeDomain;

        public override TKey CurrentKey => timer.Key;

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            timer.Output(outputTag, value);
    }
}
