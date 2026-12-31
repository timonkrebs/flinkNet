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

using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>A test harness for testing a <see cref="IOneInputStreamOperator{TIn, TOut}"/>.</summary>
/// <typeparam name="TIn">The input type of the operator.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
public class OneInputStreamOperatorTestHarness<TIn, TOut> : AbstractStreamOperatorTestHarness<TOut>
{
    public OneInputStreamOperatorTestHarness(
        IOneInputStreamOperator<TIn, TOut> @operator,
        int maxParallelism = 1,
        int parallelism = 1,
        int subtaskIndex = 0,
        OperatorID? operatorID = null)
        : base(@operator, maxParallelism, parallelism, subtaskIndex, operatorID)
    {
    }

    public OneInputStreamOperatorTestHarness(
        IOneInputStreamOperator<TIn, TOut> @operator,
        TestEnvironment environment,
        OperatorID? operatorID = null)
        : base(@operator, environment, operatorID)
    {
    }

    public OneInputStreamOperatorTestHarness(
        IOneInputStreamOperatorFactory<TIn, TOut> factory,
        int maxParallelism = 1,
        int parallelism = 1,
        int subtaskIndex = 0,
        OperatorID? operatorID = null)
        : base(factory, maxParallelism, parallelism, subtaskIndex, operatorID)
    {
    }

    public OneInputStreamOperatorTestHarness(
        IOneInputStreamOperatorFactory<TIn, TOut> factory,
        TestEnvironment environment,
        OperatorID? operatorID = null)
        : base(factory, environment, operatorID)
    {
    }

    public long CurrentWatermark { get; private set; }

    public IOneInputStreamOperator<TIn, TOut> OneInputOperator =>
        (IOneInputStreamOperator<TIn, TOut>)StreamOperator;

    public void ProcessElement(TIn value, long timestamp) =>
        ProcessElement(new StreamRecord<TIn>(value, timestamp));

    public void ProcessElement(StreamRecord<TIn> element)
    {
        StreamOperator.SetKeyContextElement1(element);
        OneInputOperator.ProcessElement(element);
    }

    public void ProcessElements(IEnumerable<StreamRecord<TIn>> elements)
    {
        foreach (StreamRecord<TIn> element in elements)
        {
            ProcessElement(element);
        }
    }

    public void ProcessWatermark(long watermark) => ProcessWatermark(new Watermark(watermark));

    public void ProcessWatermark(Watermark mark)
    {
        CurrentWatermark = mark.Timestamp;
        OneInputOperator.ProcessWatermark(mark);
    }

    public void ProcessWatermarkStatus(WatermarkStatus status) =>
        OneInputOperator.ProcessWatermarkStatus(status);

    public void ProcessRecordAttributes(RecordAttributes recordAttributes) =>
        OneInputOperator.ProcessRecordAttributes(recordAttributes);

    public void EndInput() => (StreamOperator as IBoundedOneInput)?.EndInput();
}
