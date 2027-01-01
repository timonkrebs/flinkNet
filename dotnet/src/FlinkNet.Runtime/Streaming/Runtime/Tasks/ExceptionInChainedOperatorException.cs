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
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.Tasks;

/// <summary>
/// A special exception that signifies that the cause exception came from a chained operator.
///
/// <para>A function that catches its own exceptions therefore does not catch those of the operators that
/// process its results, for example a <see cref="FormatException"/>.</para>
///
/// <para>PORT NOTE: an exception is only wrapped once, regardless of the number of operators that it has
/// passed. In Java, each of them wraps it again, and the task removes all of these exceptions in the
/// end.</para>
/// </summary>
/// <param name="cause">The exception of the chained operator.</param>
[Internal]
public class ExceptionInChainedOperatorException(Exception cause)
    : FlinkRuntimeException("Could not forward element to next operator", cause)
{
    /// <summary>Whether an exception still has to be wrapped before it leaves an operator.</summary>
    internal static bool ShouldWrap(Exception exception) =>
        exception is not ExceptionInChainedOperatorException;

    /// <summary>The exception for a record that an operator has sent to a side output with the same id as
    /// another side output, but with another type.</summary>
    internal static InvalidCastException WrongTypeOfSideOutput<TSide>(OutputTag outputTag) =>
        new($"Failed to push OutputTag with id '{outputTag.Id}' to operator. This can occur when multiple "
            + "OutputTags with different types but identical names are being used: the record is of the type "
            + $"{typeof(TSide)}, but the output has the type information {outputTag.TypeInfo}.");
}
