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
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>A <see cref="IStreamOperator"/> for executing
/// <see cref="ProcessFunction{TIn, TOut}"/>s.</summary>
[Internal]
public class ProcessOperator<TIn, TOut>(ProcessFunction<TIn, TOut> function)
    : AbstractUdfStreamOperator<TOut, ProcessFunction<TIn, TOut>>(function),
        IOneInputStreamOperator<TIn, TOut>
{
    [NonSerialized]
    private TimestampedCollector<TOut> _collector = null!;

    [NonSerialized]
    private NonKeyedTimerService _timerService = null!;

    [NonSerialized]
    private ProcessedElement _element = null!;

    [NonSerialized]
    private ContextImpl _context = null!;

    public override void Open()
    {
        base.Open();
        _collector = new TimestampedCollector<TOut>(Output);
        _timerService = new NonKeyedTimerService(ProcessingTimeService);
        _element = new ProcessedElement(Output);
        _context = new ContextImpl(_element, _timerService);
    }

    public void ProcessElement(StreamRecord<TIn> element)
    {
        _collector.SetTimestamp(element);
        _element.Current = element;
        UserFunction.ProcessElement(element.Value, _context, _collector);
        _element.Current = null;
    }

    public override void ProcessWatermark(Watermark mark)
    {
        base.ProcessWatermark(mark);
        _timerService.Watermark = mark.Timestamp;
    }

    private sealed class ContextImpl(ProcessedElement element, ITimerService timerService)
        : ProcessFunction<TIn, TOut>.Context
    {
        public override long? Timestamp => element.Timestamp;

        public override ITimerService TimerService => timerService;

        public override void Output<TSide>(OutputTag<TSide> outputTag, TSide value) =>
            element.Output(outputTag, value);
    }
}
