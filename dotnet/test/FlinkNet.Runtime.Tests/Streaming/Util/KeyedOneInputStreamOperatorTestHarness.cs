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
using FlinkNet.Api.Functions;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.TestUtils;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Extension of <see cref="OneInputStreamOperatorTestHarness{TIn, TOut}"/> that allows the operator
/// to get a <see cref="FlinkNet.Runtime.State.IKeyedStateBackend{TKey}"/>.</summary>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TIn">The input type of the operator.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
public class KeyedOneInputStreamOperatorTestHarness<TKey, TIn, TOut>
    : OneInputStreamOperatorTestHarness<TIn, TOut>
{
    public KeyedOneInputStreamOperatorTestHarness(
        IOneInputStreamOperator<TIn, TOut> @operator,
        Func<TIn, TKey> keySelector,
        TypeInformation<TKey> keyType,
        int maxParallelism = 1,
        int numSubtasks = 1,
        int subtaskIndex = 0)
        : base(@operator, maxParallelism, numSubtasks, subtaskIndex)
    {
        SetKey(new TestKeySelector<TIn, TKey>(keySelector), keyType);
    }

    public KeyedOneInputStreamOperatorTestHarness(
        IOneInputStreamOperator<TIn, TOut> @operator,
        Func<TIn, TKey> keySelector,
        TypeInformation<TKey> keyType,
        TestEnvironment environment)
        : base(@operator, environment)
    {
        SetKey(new TestKeySelector<TIn, TKey>(keySelector), keyType);
    }

    public KeyedOneInputStreamOperatorTestHarness(
        IOneInputStreamOperatorFactory<TIn, TOut> factory,
        Func<TIn, TKey> keySelector,
        TypeInformation<TKey> keyType,
        int maxParallelism = 1,
        int numSubtasks = 1,
        int subtaskIndex = 0)
        : base(factory, maxParallelism, numSubtasks, subtaskIndex)
    {
        SetKey(new TestKeySelector<TIn, TKey>(keySelector), keyType);
    }

    private void SetKey(IKeySelector<TIn, TKey> keySelector, TypeInformation<TKey> keyType)
    {
        StreamConfig.SetStatePartitioner(0, keySelector);
        StreamConfig.SetStateKeySerializer(keyType.CreateSerializer(ExecutionConfig.SerializerConfig));
    }

    /// <summary>The number of keys and namespaces that have state.</summary>
    public int NumKeyedStateEntries() =>
        ((ITestableKeyedStateBackend<TKey>)Operator.GetKeyedStateBackend<TKey>()!).NumKeyValueStateEntries();
}

/// <summary>Gets the key of an element with a lambda expression.</summary>
/// <param name="getKey">Gets the key.</param>
/// <typeparam name="TIn">The type of the elements.</typeparam>
/// <typeparam name="TKey">The type of the key.</typeparam>
public sealed class TestKeySelector<TIn, TKey>(Func<TIn, TKey> getKey) : IKeySelector<TIn, TKey>
{
    public TKey GetKey(TIn value) => getKey(value);
}
