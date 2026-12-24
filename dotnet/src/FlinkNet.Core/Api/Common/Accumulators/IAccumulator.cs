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

namespace FlinkNet.Api.Common.Accumulators;

/// <summary>
/// An accumulator with any types, see <see cref="IAccumulator{TValue, TResult}"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>Accumulator&lt;?, ?&gt;</c>. An accumulator has to implement the
/// generic interface, which implements the internal members of this one.</para>
/// </summary>
[Public]
public interface IAccumulator
{
    /// <summary>Reset the local value. This only affects the current UDF context.</summary>
    void ResetLocal();

    internal object? GetUntypedLocalValue();

    internal void MergeUntyped(IAccumulator other);

    internal IAccumulator CloneUntyped();
}

/// <summary>
/// Accumulators collect distributed statistics or aggregates from user functions and operators. Each
/// parallel instance creates and updates its own accumulator object, and the different parallel
/// instances of the accumulator are later merged by the system at the end of the job. The result can be
/// obtained from the result of a job execution, or from the web runtime monitor.
///
/// <para>The accumulators are inspired by the Hadoop/MapReduce counters.</para>
///
/// <para>The type added to the accumulator might differ from the type returned. This is the case e.g. for
/// a set-accumulator: We add single objects, but the result is a set of objects.</para>
/// </summary>
/// <typeparam name="TValue">Type of values that are added to the accumulator</typeparam>
/// <typeparam name="TResult">Type of the accumulator result as it will be reported to the
/// client</typeparam>
[Public]
public interface IAccumulator<TValue, TResult> : IAccumulator
{
    /// <summary>Adds a value to the accumulator object.</summary>
    /// <param name="value">The value to add to the accumulator object</param>
    void Add(TValue value);

    /// <summary>The local value from the current UDF context.</summary>
    TResult LocalValue { get; }

    /// <summary>Used by system internally to merge the collected parts of an accumulator at the end of the
    /// job.</summary>
    /// <param name="other">Reference to accumulator to merge in.</param>
    void Merge(IAccumulator<TValue, TResult> other);

    /// <summary>Duplicates the accumulator.</summary>
    /// <returns>The duplicated accumulator.</returns>
    IAccumulator<TValue, TResult> Clone();

    object? IAccumulator.GetUntypedLocalValue() => LocalValue;

    void IAccumulator.MergeUntyped(IAccumulator other) => Merge((IAccumulator<TValue, TResult>)other);

    IAccumulator IAccumulator.CloneUntyped() => Clone();
}
