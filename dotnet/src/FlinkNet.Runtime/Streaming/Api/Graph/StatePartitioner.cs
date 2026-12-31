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
using FlinkNet.Api.Functions;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Api.Graph;

/// <summary>
/// The selector that an operator uses to extract the key of the records from one of its inputs, by which its
/// state is partitioned.
///
/// <para>PORT NOTE: stands in for Java's <c>KeySelector&lt;?, ?&gt;</c>. The types of the record and of its
/// key are only known where the selector is defined. So this class also sets the key at the state of the
/// operator, which saves an object per record for keys such as numbers.</para>
/// </summary>
[Internal]
public abstract class StatePartitioner
{
    private protected StatePartitioner()
    {
    }

    /// <summary>Makes the key of the record the current key of the operator's state.</summary>
    internal abstract void SetCurrentKey(StreamRecord record, StreamOperatorStateHandler stateHandler);
}

/// <summary>The selector that an operator uses to extract the key of the records from one of its
/// inputs.</summary>
/// <param name="keySelector">The selector for the key of a value.</param>
/// <typeparam name="TIn">The type of the values.</typeparam>
/// <typeparam name="TKey">The type of the key.</typeparam>
[Internal]
public sealed class StatePartitioner<TIn, TKey>(IKeySelector<TIn, TKey> keySelector) : StatePartitioner
{
    public IKeySelector<TIn, TKey> KeySelector { get; } = keySelector;

    internal override void SetCurrentKey(StreamRecord record, StreamOperatorStateHandler stateHandler) =>
        stateHandler.SetCurrentKey(KeySelector.GetKey(((StreamRecord<TIn>)record).Value));
}
