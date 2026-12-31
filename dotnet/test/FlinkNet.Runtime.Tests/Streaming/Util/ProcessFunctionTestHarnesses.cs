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

using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Operators.Co;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>This class provides static factory methods to create test harnesses for the various process
/// functions.</summary>
public static class ProcessFunctionTestHarnesses
{
    /// <summary>Returns an initialized test harness for <see cref="ProcessFunction{TIn, TOut}"/>.</summary>
    /// <param name="function">instance of a <see cref="ProcessFunction{TIn, TOut}"/> under test</param>
    /// <typeparam name="TIn">type of input stream elements</typeparam>
    /// <typeparam name="TOut">type of output stream elements</typeparam>
    /// <returns><see cref="OneInputStreamOperatorTestHarness{TIn, TOut}"/> wrapped around
    /// <paramref name="function"/></returns>
    public static OneInputStreamOperatorTestHarness<TIn, TOut> ForProcessFunction<TIn, TOut>(
        ProcessFunction<TIn, TOut> function)
    {
        ArgumentNullException.ThrowIfNull(function);
        var testHarness =
            new OneInputStreamOperatorTestHarness<TIn, TOut>(new ProcessOperator<TIn, TOut>(function));
        testHarness.Open();
        return testHarness;
    }

    /// <summary>Returns an initialized test harness for
    /// <see cref="KeyedProcessFunction{TKey, TIn, TOut}"/>.</summary>
    public static KeyedOneInputStreamOperatorTestHarness<TKey, TIn, TOut>
        ForKeyedProcessFunction<TKey, TIn, TOut>(
            KeyedProcessFunction<TKey, TIn, TOut> function,
            Func<TIn, TKey> keySelector,
            TypeInformation<TKey> keyType)
    {
        ArgumentNullException.ThrowIfNull(function);
        var testHarness = new KeyedOneInputStreamOperatorTestHarness<TKey, TIn, TOut>(
            new KeyedProcessOperator<TKey, TIn, TOut>(function), keySelector, keyType);
        testHarness.Open();
        return testHarness;
    }

    /// <summary>Returns an initialized test harness for
    /// <see cref="CoProcessFunction{TIn1, TIn2, TOut}"/>.</summary>
    public static TwoInputStreamOperatorTestHarness<TIn1, TIn2, TOut>
        ForCoProcessFunction<TIn1, TIn2, TOut>(CoProcessFunction<TIn1, TIn2, TOut> function)
    {
        ArgumentNullException.ThrowIfNull(function);
        var testHarness = new TwoInputStreamOperatorTestHarness<TIn1, TIn2, TOut>(
            new CoProcessOperator<TIn1, TIn2, TOut>(function));
        testHarness.Open();
        return testHarness;
    }

    /// <summary>Returns an initialized test harness for
    /// <see cref="KeyedCoProcessFunction{TKey, TIn1, TIn2, TOut}"/>.</summary>
    public static KeyedTwoInputStreamOperatorTestHarness<TKey, TIn1, TIn2, TOut>
        ForKeyedCoProcessFunction<TKey, TIn1, TIn2, TOut>(
            KeyedCoProcessFunction<TKey, TIn1, TIn2, TOut> function,
            Func<TIn1, TKey> keySelector1,
            Func<TIn2, TKey> keySelector2,
            TypeInformation<TKey> keyType)
    {
        ArgumentNullException.ThrowIfNull(function);
        var testHarness = new KeyedTwoInputStreamOperatorTestHarness<TKey, TIn1, TIn2, TOut>(
            new KeyedCoProcessOperator<TKey, TIn1, TIn2, TOut>(function),
            keySelector1,
            keySelector2,
            keyType);
        testHarness.Open();
        return testHarness;
    }

    /// <summary>Returns an initialized test harness for
    /// <see cref="BroadcastProcessFunction{TIn1, TIn2, TOut}"/>.</summary>
    public static BroadcastOperatorTestHarness<TIn1, TIn2, TOut>
        ForBroadcastProcessFunction<TIn1, TIn2, TOut>(
            BroadcastProcessFunction<TIn1, TIn2, TOut> function, params IMapStateDescriptor[] descriptors)
    {
        ArgumentNullException.ThrowIfNull(function);
        var testHarness = new BroadcastOperatorTestHarness<TIn1, TIn2, TOut>(
            new CoBroadcastWithNonKeyedOperator<TIn1, TIn2, TOut>(function, descriptors));
        testHarness.Open();
        return testHarness;
    }

    /// <summary>Returns an initialized test harness for
    /// <see cref="KeyedBroadcastProcessFunction{TKey, TIn1, TIn2, TOut}"/>.</summary>
    public static KeyedBroadcastOperatorTestHarness<TKey, TIn1, TIn2, TOut>
        ForKeyedBroadcastProcessFunction<TKey, TIn1, TIn2, TOut>(
            KeyedBroadcastProcessFunction<TKey, TIn1, TIn2, TOut> function,
            Func<TIn1, TKey> keySelector,
            TypeInformation<TKey> keyType,
            params IMapStateDescriptor[] descriptors)
    {
        ArgumentNullException.ThrowIfNull(function);
        var testHarness = new KeyedBroadcastOperatorTestHarness<TKey, TIn1, TIn2, TOut>(
            new CoBroadcastWithKeyedOperator<TKey, TIn1, TIn2, TOut>(function, descriptors),
            keySelector,
            keyType);
        testHarness.Open();
        return testHarness;
    }
}
