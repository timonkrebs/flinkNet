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

/// <summary>Passes the main output of an operator directly to the next operator in the chain.</summary>
/// <param name="input">The next operator.</param>
/// <param name="serializer">Copies the values for the next operator, or null if it gets the same
/// objects.</param>
/// <param name="prevNumRecordsOut">Counts the records that the previous operator has sent, or null if they
/// are already counted somewhere else.</param>
/// <param name="curOperatorMetricGroup">The metrics of the next operator.</param>
/// <typeparam name="T">The type of the records.</typeparam>
internal sealed class ChainingOutput<T>(
    IInput<T> input,
    TypeSerializer<T>? serializer,
    ICounter? prevNumRecordsOut,
    IOperatorMetricGroup curOperatorMetricGroup)
    : ChainedInputOutput<T>(input, serializer, prevNumRecordsOut, curOperatorMetricGroup),
        IOutputWithChainingCheck<StreamRecord<T>>
{
    public void Collect(StreamRecord<T> record) => PushToOperator(record);

    public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record)
    {
        // we are not responsible for emitting to a side output.
    }

    public bool CollectAndCheckIfChained(StreamRecord<T> record)
    {
        PushToOperator(record);
        return false;
    }

    public bool CollectAndCheckIfChained<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record) =>
        false;
}
