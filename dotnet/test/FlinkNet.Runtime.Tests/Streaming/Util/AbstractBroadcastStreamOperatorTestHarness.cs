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
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Base class for broadcast stream operator test harnesses.</summary>
/// <typeparam name="TIn1">The type of the elements.</typeparam>
/// <typeparam name="TIn2">The type of the broadcast elements.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
public abstract class AbstractBroadcastStreamOperatorTestHarness<TIn1, TIn2, TOut>(
    ITwoInputStreamOperator<TIn1, TIn2, TOut> @operator,
    int maxParallelism,
    int parallelism,
    int subtaskIndex)
    : AbstractStreamOperatorTestHarness<TOut>(@operator, maxParallelism, parallelism, subtaskIndex)
{
    public ITwoInputStreamOperator<TIn1, TIn2, TOut> TwoInputOperator => @operator;

    public IBroadcastState<TStateKey, TValue> GetBroadcastState<TStateKey, TValue>(
        MapStateDescriptor<TStateKey, TValue> stateDescriptor)
        where TStateKey : notnull =>
        Operator.OperatorStateBackend.GetBroadcastState(stateDescriptor);

    public void ProcessElement(StreamRecord<TIn1> element)
    {
        TwoInputOperator.SetKeyContextElement1(element);
        TwoInputOperator.ProcessElement1(element);
    }

    public void ProcessElement(TIn1 value, long timestamp) =>
        ProcessElement(new StreamRecord<TIn1>(value, timestamp));

    public void ProcessBroadcastElement(StreamRecord<TIn2> element)
    {
        TwoInputOperator.SetKeyContextElement2(element);
        TwoInputOperator.ProcessElement2(element);
    }

    public void ProcessBroadcastElement(TIn2 value, long timestamp) =>
        ProcessBroadcastElement(new StreamRecord<TIn2>(value, timestamp));

    public void ProcessWatermark(Watermark mark) => TwoInputOperator.ProcessWatermark1(mark);

    public void ProcessBroadcastWatermark(Watermark mark) => TwoInputOperator.ProcessWatermark2(mark);

    public void ProcessWatermark(long timestamp) => ProcessWatermark(new Watermark(timestamp));

    public void ProcessBroadcastWatermark(long timestamp) =>
        ProcessBroadcastWatermark(new Watermark(timestamp));

    public void Watermark(long timestamp)
    {
        ProcessWatermark(timestamp);
        ProcessBroadcastWatermark(timestamp);
    }
}
