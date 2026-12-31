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

using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>
/// A test harness for testing a <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/>.
///
/// <para>This mock task provides the operator with a basic runtime context and allows pushing elements and
/// watermarks into the operator. <see cref="AbstractStreamOperatorTestHarness{TOut}.Output"/>s representing
/// the emitted elements and watermarks can be retrieved.</para>
/// </summary>
/// <typeparam name="TIn1">The type of the first input.</typeparam>
/// <typeparam name="TIn2">The type of the second input.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
public class TwoInputStreamOperatorTestHarness<TIn1, TIn2, TOut> : AbstractStreamOperatorTestHarness<TOut>
{
    private readonly ITwoInputStreamOperator<TIn1, TIn2, TOut> _twoInputOperator;

    public TwoInputStreamOperatorTestHarness(
        ITwoInputStreamOperator<TIn1, TIn2, TOut> @operator,
        int maxParallelism = 1,
        int numSubtasks = 1,
        int subtaskIndex = 0)
        : base(@operator, maxParallelism, numSubtasks, subtaskIndex)
    {
        _twoInputOperator = @operator;
    }

    public TwoInputStreamOperatorTestHarness(
        ITwoInputStreamOperator<TIn1, TIn2, TOut> @operator, TestEnvironment environment)
        : base(@operator, environment)
    {
        _twoInputOperator = @operator;
    }

    public void ProcessElement1(StreamRecord<TIn1> element)
    {
        _twoInputOperator.SetKeyContextElement1(element);
        _twoInputOperator.ProcessElement1(element);
    }

    public void ProcessElement1(TIn1 value, long timestamp) =>
        ProcessElement1(new StreamRecord<TIn1>(value, timestamp));

    public void ProcessElement2(StreamRecord<TIn2> element)
    {
        _twoInputOperator.SetKeyContextElement2(element);
        _twoInputOperator.ProcessElement2(element);
    }

    public void ProcessElement2(TIn2 value, long timestamp) =>
        ProcessElement2(new StreamRecord<TIn2>(value, timestamp));

    public void ProcessWatermark1(Watermark mark) => _twoInputOperator.ProcessWatermark1(mark);

    public void ProcessWatermark2(Watermark mark) => _twoInputOperator.ProcessWatermark2(mark);

    public void ProcessBothWatermarks(Watermark mark)
    {
        _twoInputOperator.ProcessWatermark1(mark);
        _twoInputOperator.ProcessWatermark2(mark);
    }

    public void ProcessWatermarkStatus1(WatermarkStatus watermarkStatus) =>
        _twoInputOperator.ProcessWatermarkStatus1(watermarkStatus);

    public void ProcessWatermarkStatus2(WatermarkStatus watermarkStatus) =>
        _twoInputOperator.ProcessWatermarkStatus2(watermarkStatus);

    public void ProcessRecordAttributes1(RecordAttributes recordAttributes) =>
        _twoInputOperator.ProcessRecordAttributes1(recordAttributes);

    public void ProcessRecordAttributes2(RecordAttributes recordAttributes) =>
        _twoInputOperator.ProcessRecordAttributes2(recordAttributes);

    public void EndInput1() => (StreamOperator as IBoundedMultiInput)?.EndInput(1);

    public void EndInput2() => (StreamOperator as IBoundedMultiInput)?.EndInput(2);
}
