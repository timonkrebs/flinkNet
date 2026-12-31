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
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators.Co;

/// <summary>A <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/> for executing
/// <see cref="BroadcastProcessFunction{TIn1, TIn2, TOut}"/>s.</summary>
/// <typeparam name="TIn1">The input type of the keyed (non-broadcast) side.</typeparam>
/// <typeparam name="TIn2">The input type of the broadcast side.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
[Internal]
public class CoBroadcastWithNonKeyedOperator<TIn1, TIn2, TOut>
    : AbstractUdfStreamOperator<TOut, BroadcastProcessFunction<TIn1, TIn2, TOut>>,
        ITwoInputStreamOperator<TIn1, TIn2, TOut>
{
    private readonly IReadOnlyList<IMapStateDescriptor> _broadcastStateDescriptors;

    [NonSerialized]
    private TimestampedCollector<TOut> _collector = null!;

    [NonSerialized]
    private NonKeyedTimerService _timerService = null!;

    [NonSerialized]
    private ProcessedElement _element = null!;

    [NonSerialized]
    private ReadWriteContextImpl _rwContext = null!;

    [NonSerialized]
    private ReadOnlyContextImpl _rContext = null!;

    public CoBroadcastWithNonKeyedOperator(
        BroadcastProcessFunction<TIn1, TIn2, TOut> function,
        IReadOnlyList<IMapStateDescriptor> broadcastStateDescriptors)
        : base(function)
    {
        ArgumentNullException.ThrowIfNull(broadcastStateDescriptors);
        _broadcastStateDescriptors = broadcastStateDescriptors;
    }

    public override void Open()
    {
        base.Open();

        _collector = new TimestampedCollector<TOut>(Output);
        _timerService = new NonKeyedTimerService(ProcessingTimeService);
        _element = new ProcessedElement(Output);

        var broadcastStates =
            new BroadcastStates(_broadcastStateDescriptors, OperatorStateBackend, ExecutionConfig);
        _rwContext = new ReadWriteContextImpl(_element, _timerService, broadcastStates);
        _rContext = new ReadOnlyContextImpl(_element, _timerService, broadcastStates);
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

    public override void ProcessWatermark(Watermark mark)
    {
        base.ProcessWatermark(mark);
        _timerService.Watermark = mark.Timestamp;
    }

    private sealed class ReadWriteContextImpl(
        ProcessedElement element, ITimerService timerService, BroadcastStates broadcastStates)
        : BroadcastProcessFunction<TIn1, TIn2, TOut>.Context
    {
        public override long? Timestamp => element.Timestamp;

        public override IBroadcastState<TKey, TValue> GetBroadcastState<TKey, TValue>(
            MapStateDescriptor<TKey, TValue> stateDescriptor) =>
            broadcastStates.Get(stateDescriptor);

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            element.Output(outputTag, value);

        public override long CurrentProcessingTime() => timerService.CurrentProcessingTime();

        public override long CurrentWatermark() => timerService.CurrentWatermark();
    }

    private sealed class ReadOnlyContextImpl(
        ProcessedElement element, ITimerService timerService, BroadcastStates broadcastStates)
        : BroadcastProcessFunction<TIn1, TIn2, TOut>.ReadOnlyContext
    {
        public override long? Timestamp => element.Timestamp;

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            element.Output(outputTag, value);

        public override long CurrentProcessingTime() => timerService.CurrentProcessingTime();

        public override long CurrentWatermark() => timerService.CurrentWatermark();

        public override IReadOnlyBroadcastState<TKey, TValue> GetBroadcastState<TKey, TValue>(
            MapStateDescriptor<TKey, TValue> stateDescriptor) =>
            broadcastStates.Get(stateDescriptor);
    }
}
