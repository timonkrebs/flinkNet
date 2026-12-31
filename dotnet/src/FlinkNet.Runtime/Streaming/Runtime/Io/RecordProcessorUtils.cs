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

using System.Reflection;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Runtime.Io;

/// <summary>
/// Utility class for creating record processor for <see cref="IInput{TIn}"/> <see cref="IStreamOperator"/>.
///
/// <para>PORT NOTE: the asynchronous processing of state follows with the state backends that support
/// it.</para>
/// </summary>
public static class RecordProcessorUtils
{
    /// <summary>Get record processor for <see cref="IInput{TIn}"/>, which will omit call of
    /// <see cref="IInput{TIn}.SetKeyContextElement"/> if it doesn't have key context.</summary>
    /// <param name="input">the <see cref="IInput{TIn}"/></param>
    /// <returns>the record processor</returns>
    public static Action<StreamRecord<T>> GetRecordProcessor<T>(IInput<T> input)
    {
        bool canOmitSetKeyContext = FindAbstractStreamOperator(input) is { } abstractOperator
            ? !((IKeyContextHandler)input).HasKeyContext1
                && !IsOverridden(input, abstractOperator, nameof(IStreamOperator.SetKeyContextElement1))
                && !SetsKeyContextItself(input)
            : input is IKeyContextHandler { HasKeyContext: false };

        return canOmitSetKeyContext
            ? input.ProcessElement
            : record =>
            {
                input.SetKeyContextElement(record);
                input.ProcessElement(record);
            };
    }

    /// <summary>Get record processor for the first input of
    /// <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/>, which will omit call of
    /// <see cref="IStreamOperator.SetKeyContextElement1"/> if it doesn't have key context.</summary>
    /// <param name="operator">the <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/></param>
    /// <returns>the record processor</returns>
    public static Action<StreamRecord<TIn1>> GetRecordProcessor1<TIn1, TIn2, TOut>(
        ITwoInputStreamOperator<TIn1, TIn2, TOut> @operator)
    {
        bool canOmitSetKeyContext = @operator is IKeyContextHandler { HasKeyContext1: false }
            && !IsOverridden(
                @operator,
                FindAbstractStreamOperator(@operator),
                nameof(IStreamOperator.SetKeyContextElement1));

        return canOmitSetKeyContext
            ? @operator.ProcessElement1
            : record =>
            {
                @operator.SetKeyContextElement1(record);
                @operator.ProcessElement1(record);
            };
    }

    /// <summary>Get record processor for the second input of
    /// <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/>, which will omit call of
    /// <see cref="IStreamOperator.SetKeyContextElement2"/> if it doesn't have key context.</summary>
    /// <param name="operator">the <see cref="ITwoInputStreamOperator{TIn1, TIn2, TOut}"/></param>
    /// <returns>the record processor</returns>
    public static Action<StreamRecord<TIn2>> GetRecordProcessor2<TIn1, TIn2, TOut>(
        ITwoInputStreamOperator<TIn1, TIn2, TOut> @operator)
    {
        bool canOmitSetKeyContext = @operator is IKeyContextHandler { HasKeyContext2: false }
            && !IsOverridden(
                @operator,
                FindAbstractStreamOperator(@operator),
                nameof(IStreamOperator.SetKeyContextElement2));

        return canOmitSetKeyContext
            ? @operator.ProcessElement2
            : record =>
            {
                @operator.SetKeyContextElement2(record);
                @operator.ProcessElement2(record);
            };
    }

    /// <summary>The <see cref="AbstractStreamOperator{TOut}"/> from which an operator is derived, or null if
    /// there is none.</summary>
    private static Type? FindAbstractStreamOperator(object @operator)
    {
        for (Type? type = @operator.GetType(); type is not null; type = type.BaseType)
        {
            if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(AbstractStreamOperator<>))
            {
                return type;
            }
        }

        return null;
    }

    /// <summary>
    /// Whether an operator overrides a method of the <see cref="AbstractStreamOperator{TOut}"/>.
    ///
    /// <para>Since <see cref="AbstractStreamOperator{TOut}"/> is public, we need to check whether the
    /// "SetKeyContextElement" is overridden by the (user-implemented) subclass. If it is overridden, we
    /// cannot omit it due to the subclass may maintain different key selectors on its own.</para>
    /// </summary>
    private static bool IsOverridden(object @operator, Type? abstractOperator, string methodName) =>
        abstractOperator is not null
            && @operator.GetType().GetMethod(methodName, [typeof(StreamRecord)])!.DeclaringType
                != abstractOperator;

    /// <summary>Whether an operator implements <see cref="IInput{TIn}.SetKeyContextElement"/> itself, instead
    /// of using that of the <see cref="IOneInputStreamOperator{TIn, TOut}"/>.</summary>
    private static bool SetsKeyContextItself<T>(IInput<T> input)
    {
        InterfaceMapping mapping = input.GetType().GetInterfaceMap(typeof(IInput<T>));
        int index = Array.FindIndex(
            mapping.InterfaceMethods, method => method.Name == nameof(IInput<T>.SetKeyContextElement));
        return !mapping.TargetMethods[index].DeclaringType!.IsInterface;
    }
}
