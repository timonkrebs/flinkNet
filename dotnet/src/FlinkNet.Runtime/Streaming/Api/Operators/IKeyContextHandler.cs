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

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>
/// This interface is used to optimize the calls of <see cref="IInput{TIn}.SetKeyContextElement"/>,
/// <see cref="IStreamOperator.SetKeyContextElement1"/> and
/// <see cref="IStreamOperator.SetKeyContextElement2"/>. We can decide (at the inputs/operators
/// initialization) whether to omit the calls of "SetKeyContextElement" according to the value of
/// <see cref="HasKeyContext"/>. In this way, we can omit the calls of "SetKeyContextElement" for
/// inputs/operators that don't have "KeyContext".
///
/// <para>All inputs/operators that want to optimize the "SetKeyContextElement" calls should implement this
/// interface.</para>
/// </summary>
[Internal]
public interface IKeyContextHandler
{
    /// <summary>Whether the <see cref="IInput{TIn}"/> has "KeyContext". If false, we can omit the call of
    /// <see cref="IInput{TIn}.SetKeyContextElement"/> for each record.</summary>
    bool HasKeyContext => HasKeyContext1;

    /// <summary>Whether the first input of <see cref="IStreamOperator"/> has "KeyContext". If false, we can
    /// omit the call of <see cref="IStreamOperator.SetKeyContextElement1"/> for each record arrived on the
    /// first input.</summary>
    bool HasKeyContext1 => true;

    /// <summary>Whether the second input of <see cref="IStreamOperator"/> has "KeyContext". If false, we can
    /// omit the call of <see cref="IStreamOperator.SetKeyContextElement2"/> for each record arrived on the
    /// second input.</summary>
    bool HasKeyContext2 => true;
}
