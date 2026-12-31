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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>A <see cref="IStreamOperator"/> for executing
/// <see cref="IFlatMapFunction{TIn, TOut}"/>s.</summary>
[Internal]
public class StreamFlatMap<TIn, TOut>(IFlatMapFunction<TIn, TOut> flatMapper)
    : AbstractUdfStreamOperator<TOut, IFlatMapFunction<TIn, TOut>>(flatMapper),
        IOneInputStreamOperator<TIn, TOut>
{
    [NonSerialized]
    private TimestampedCollector<TOut> _collector = null!;

    public override void Open()
    {
        base.Open();

        _collector = new TimestampedCollector<TOut>(Output);
    }

    public void ProcessElement(StreamRecord<TIn> element)
    {
        _collector.SetTimestamp(element);
        UserFunction.FlatMap(element.Value, _collector);
    }
}
