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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Streaming.Runtime.StreamRecords;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>A <see cref="IStreamOperator"/> for executing projections on streams.</summary>
/// <param name="fields">The positions of the fields that the result consists of.</param>
/// <param name="outSerializer">Creates the tuple for the result.</param>
/// <typeparam name="TIn">The type of the elements, which has to be a tuple.</typeparam>
/// <typeparam name="TOut">The type of the result.</typeparam>
[Internal]
public class StreamProject<TIn, TOut>(int[] fields, TypeSerializer<TOut> outSerializer)
    : AbstractStreamOperator<TOut>, IOneInputStreamOperator<TIn, TOut>
    where TOut : Tuple
{
    [NonSerialized]
    private StreamRecord<TOut> _result = null!;

    public override void Open()
    {
        base.Open();
        _result = new StreamRecord<TOut>(outSerializer.CreateInstance());
    }

    public void ProcessElement(StreamRecord<TIn> element)
    {
        var tuple = (Tuple)(object)element.Value!;
        TOut outTuple = _result.Value;
        for (int i = 0; i < fields.Length; i++)
        {
            outTuple.SetField(tuple.GetField<object>(fields[i]), i);
        }

        Output.Collect(element.CopyTo(outTuple, _result));
    }
}
