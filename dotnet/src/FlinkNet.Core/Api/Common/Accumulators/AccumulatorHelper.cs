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

using System.Collections;
using System.Text;
using FlinkNet.Annotations;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Api.Common.Accumulators;

/// <summary>
/// Helper functions for the interaction with <see cref="IAccumulator{TValue, TResult}"/>.
///
/// <para>PORT NOTE: the methods that read serialized results follow with the runtime, which serializes
/// them.</para>
/// </summary>
[Internal]
public static class AccumulatorHelper
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(AccumulatorHelper));

    /// <summary>Merge two collections of accumulators. The second will be merged into the
    /// first.</summary>
    /// <param name="target">The collection of accumulators that will be updated</param>
    /// <param name="toMerge">The collection of accumulators that will be merged into the other</param>
    public static void MergeInto(
        IDictionary<string, OptionalFailure<IAccumulator>> target,
        IReadOnlyDictionary<string, IAccumulator> toMerge)
    {
        foreach ((string name, IAccumulator other) in toMerge)
        {
            if (!target.TryGetValue(name, out OptionalFailure<IAccumulator>? own))
            {
                // Create initial counter (copy!)
                target[name] = CatchFailure(name, other.CloneUntyped);
            }
            else if (!own.IsFailure)
            {
                IAccumulator accumulator = own.GetUnchecked();
                // Both should have the same type
                CompareAccumulatorTypes(name, accumulator.GetType(), other.GetType());
                // Merge target counter with other counter
                target[name] = CatchFailure(name, () =>
                {
                    accumulator.MergeUntyped(other.CloneUntyped());
                    return accumulator;
                });
            }
        }
    }

    /// <summary>
    /// Compare both types and throw <see cref="NotSupportedException"/> if they differ.
    ///
    /// <para>PORT NOTE: this includes the types of the elements. Java does not know them at runtime, so a
    /// list of strings and a list of numbers with the same name are merged there. For two types with the same
    /// name, Java names their class loaders and the port their assemblies.</para>
    /// </summary>
    public static void CompareAccumulatorTypes(string name, Type first, Type second)
    {
        ArgumentNullException.ThrowIfNull(first);
        ArgumentNullException.ThrowIfNull(second);

        if (first != second)
        {
            // types of two assemblies can have the same name
            bool sameName = first.ToString() == second.ToString();
            throw new NotSupportedException(
                "The accumulator object '" + name + "' was created with two different types: "
                    + (sameName ? first.AssemblyQualifiedName : first) + " and "
                    + (sameName ? second.AssemblyQualifiedName : second));
        }
    }

    /// <summary>Transform the dictionary with accumulators into a dictionary containing only the
    /// results.</summary>
    public static IDictionary<string, OptionalFailure<object?>> ToResultMap(
        IReadOnlyDictionary<string, IAccumulator> accumulators) =>
        accumulators.ToDictionary(
            entry => entry.Key,
            entry => CatchFailure(entry.Key, entry.Value.GetUntypedLocalValue));

    // PORT NOTE: the exception also has the name of the accumulator, which Java only logs
    private static OptionalFailure<T> CatchFailure<T>(string name, Func<T> supplier) =>
        OptionalFailure<T>.CreateFrom(() =>
        {
            try
            {
                return supplier();
            }
            catch (Exception e)
            {
                Log.LogError(e, "Unexpected error while handling accumulator [{Name}]", name);
                throw new FlinkException("Unexpected error while handling accumulator [" + name + "]", e);
            }
        });

    /// <summary>Prints the results, one per line, with their types.</summary>
    public static string GetResultsFormatted(IDictionary<string, object?> map)
    {
        var builder = new StringBuilder();
        foreach ((string name, object? value) in map)
        {
            builder.Append("- ").Append(name);
            if (value is not null)
            {
                builder.Append(" (").Append(value.GetType()).Append(')');
            }
            if (value is IEnumerable elements and not (string or IDictionary))
            {
                builder.Append(" [").Append(elements.Cast<object?>().Count()).Append(" elements]");
            }
            else
            {
                builder.Append(": ").Append(JavaPrimitives.DeepToString(value));
            }
            builder.Append(Environment.NewLine);
        }
        return builder.ToString();
    }

    public static IDictionary<string, IAccumulator> Copy(
        IReadOnlyDictionary<string, IAccumulator> accumulators) =>
        accumulators.ToDictionary(entry => entry.Key, entry => entry.Value.CloneUntyped());
}
