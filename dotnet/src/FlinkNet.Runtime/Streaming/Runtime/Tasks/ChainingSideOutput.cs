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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Metrics;
using FlinkNet.Metrics.Groups;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// Passes a side output of an operator directly to the next operator in the chain.
///
/// <para>PORT NOTE: this is a <c>ChainingOutput</c> with an output tag in Java. The records of a side output
/// have another type than those of the main output, which needs its own class in .NET.</para>
/// </summary>
/// <param name="input">The next operator.</param>
/// <param name="serializer">Copies the values for the next operator, or null if it gets the same
/// objects.</param>
/// <param name="prevNumRecordsOut">Counts the records that the previous operator has sent, or null if they
/// are already counted somewhere else.</param>
/// <param name="curOperatorMetricGroup">The metrics of the next operator.</param>
/// <param name="outputTag">The side output.</param>
/// <typeparam name="TOut">The type of the records in the main output of the previous operator.</typeparam>
/// <typeparam name="TIn">The type of the records in the side output.</typeparam>
internal sealed class ChainingSideOutput<TOut, TIn>(
    IInput<TIn> input,
    TypeSerializer<TIn>? serializer,
    ICounter? prevNumRecordsOut,
    IOperatorMetricGroup curOperatorMetricGroup,
    OutputTag<TIn> outputTag)
    : ChainedInputOutput<TIn>(input, serializer, prevNumRecordsOut, curOperatorMetricGroup),
        IOutputWithChainingCheck<StreamRecord<TOut>>
{
    private readonly OutputTag<TIn> _outputTag = outputTag;

    public void Collect(StreamRecord<TOut> record)
    {
        // we are not responsible for emitting to the main output.
    }

    public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record)
    {
        if (!OutputTag.IsResponsibleFor(_outputTag, outputTag))
        {
            // we are not responsible for emitting to the side-output specified by this OutputTag.
            return;
        }

        if (record is not StreamRecord<TIn> recordOfInput)
        {
            throw new ExceptionInChainedOperatorException(
                ExceptionInChainedOperatorException.WrongTypeOfSideOutput<TSide>(_outputTag));
        }

        PushToOperator(recordOfInput);
    }

    public bool CollectAndCheckIfChained(StreamRecord<TOut> record) => false;

    public bool CollectAndCheckIfChained<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record)
    {
        Collect(outputTag, record);
        return false;
    }
}
