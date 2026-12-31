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

using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Extension of <see cref="TwoInputStreamOperatorTestHarness{TIn1, TIn2, TOut}"/> that allows the
/// operator to get a <see cref="FlinkNet.Runtime.State.IKeyedStateBackend{TKey}"/>.</summary>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TIn1">The type of the first input.</typeparam>
/// <typeparam name="TIn2">The type of the second input.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
public class KeyedTwoInputStreamOperatorTestHarness<TKey, TIn1, TIn2, TOut>
    : TwoInputStreamOperatorTestHarness<TIn1, TIn2, TOut>
{
    public KeyedTwoInputStreamOperatorTestHarness(
        ITwoInputStreamOperator<TIn1, TIn2, TOut> @operator,
        Func<TIn1, TKey> keySelector1,
        Func<TIn2, TKey>? keySelector2,
        TypeInformation<TKey> keyType,
        int maxParallelism = 1,
        int numSubtasks = 1,
        int subtaskIndex = 0)
        : base(@operator, maxParallelism, numSubtasks, subtaskIndex)
    {
        SetKey(keySelector1, keySelector2, keyType);
    }

    public KeyedTwoInputStreamOperatorTestHarness(
        ITwoInputStreamOperator<TIn1, TIn2, TOut> @operator,
        Func<TIn1, TKey> keySelector1,
        Func<TIn2, TKey>? keySelector2,
        TypeInformation<TKey> keyType,
        TestEnvironment environment)
        : base(@operator, environment)
    {
        SetKey(keySelector1, keySelector2, keyType);
    }

    private void SetKey(
        Func<TIn1, TKey> keySelector1, Func<TIn2, TKey>? keySelector2, TypeInformation<TKey> keyType)
    {
        StreamConfig.SetStatePartitioner(0, new TestKeySelector<TIn1, TKey>(keySelector1));
        if (keySelector2 is not null)
        {
            StreamConfig.SetStatePartitioner(1, new TestKeySelector<TIn2, TKey>(keySelector2));
        }
        StreamConfig.SetStateKeySerializer(keyType.CreateSerializer(ExecutionConfig.SerializerConfig));
    }

    /// <summary>The number of keys and namespaces that have state.</summary>
    public int NumKeyedStateEntries() =>
        ((ITestableKeyedStateBackend<TKey>)Operator.GetKeyedStateBackend<TKey>()!).NumKeyValueStateEntries();

    public void EndAllInputs()
    {
        EndInput1();
        EndInput2();
    }
}
