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
using FlinkNet.Streaming.Api.Operators.Co;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>A test harness for testing a
/// <see cref="CoBroadcastWithKeyedOperator{TKey, TIn1, TIn2, TOut}"/>.</summary>
/// <typeparam name="TKey">The type of the key.</typeparam>
/// <typeparam name="TIn1">The type of the elements.</typeparam>
/// <typeparam name="TIn2">The type of the broadcast elements.</typeparam>
/// <typeparam name="TOut">The output type of the operator.</typeparam>
public class KeyedBroadcastOperatorTestHarness<TKey, TIn1, TIn2, TOut>
    : AbstractBroadcastStreamOperatorTestHarness<TIn1, TIn2, TOut>
{
    public KeyedBroadcastOperatorTestHarness(
        CoBroadcastWithKeyedOperator<TKey, TIn1, TIn2, TOut> @operator,
        Func<TIn1, TKey> keySelector,
        TypeInformation<TKey> keyType,
        int maxParallelism = 1,
        int numSubtasks = 1,
        int subtaskIndex = 0)
        : base(@operator, maxParallelism, numSubtasks, subtaskIndex)
    {
        StreamConfig.SetStatePartitioner(0, new TestKeySelector<TIn1, TKey>(keySelector));
        StreamConfig.SetStateKeySerializer(keyType.CreateSerializer(ExecutionConfig.SerializerConfig));
    }
}
