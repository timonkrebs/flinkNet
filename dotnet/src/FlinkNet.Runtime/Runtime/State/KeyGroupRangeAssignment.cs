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

using FlinkNet.Api.Dag;
using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>
/// Assigns keys to key groups, and key groups to the parallel instances of an operator.
///
/// <para>PORT NOTE: Java uses the <c>hashCode</c> of a key. In .NET, this would differ from process to
/// process, so the port computes the hash code from the content of the key, see
/// <see cref="ContentEqualityComparer"/>. A key that Java has as well is in the same key group as there,
/// except for rows with arrays of a primitive type.</para>
/// </summary>
public static class KeyGroupRangeAssignment
{
    /// <summary>The default lower bound for max parallelism if nothing was configured by the user. We have
    /// this to allow users some degree of scale-up in case they forgot to configure maximum parallelism
    /// explicitly.</summary>
    public const int DefaultLowerBoundMaxParallelism = 1 << 7;

    /// <summary>The (inclusive) upper bound for max parallelism.</summary>
    public const int UpperBoundMaxParallelism = Transformation.UpperBoundMaxParallelism;

    /// <summary>Assigns the given key to a parallel operator index.</summary>
    /// <param name="key">the key to assign</param>
    /// <param name="maxParallelism">the maximum supported parallelism, aka the number of key-groups.</param>
    /// <param name="parallelism">the current parallelism of the operator</param>
    /// <typeparam name="TKey">The type of the key.</typeparam>
    /// <returns>the index of the parallel operator to which the given key should be routed.</returns>
    /// <inheritdoc cref="AssignToKeyGroup" path="/exception"/>
    public static int AssignKeyToParallelOperator<TKey>(TKey key, int maxParallelism, int parallelism) =>
        ComputeOperatorIndexForKeyGroup(maxParallelism, parallelism, AssignToKeyGroup(key, maxParallelism));

    /// <summary>Assigns the given key to a key-group index.</summary>
    /// <param name="key">the key to assign</param>
    /// <param name="maxParallelism">the maximum supported parallelism, aka the number of key-groups.</param>
    /// <typeparam name="TKey">The type of the key.</typeparam>
    /// <returns>the key-group to which the given key is assigned</returns>
    /// <exception cref="Api.Common.Functions.InvalidTypesException">If the type of the key has private
    /// fields, so that its content is not known.</exception>
    /// <exception cref="Api.Common.InvalidProgramException">If the key would have another hash code after it
    /// has been restored: a row that only has names, or a set that is declared as an
    /// <see cref="IEnumerable{T}"/> or a similar type.</exception>
    public static int AssignToKeyGroup<TKey>(TKey key, int maxParallelism)
    {
        ArgumentNullException.ThrowIfNull(key);
        return ComputeKeyGroupForKeyHash(
            ContentEqualityComparer<TKey>.Default.GetHashCode(key), maxParallelism);
    }

    /// <summary>Assigns the given key to a key-group index.</summary>
    /// <param name="keyHash">the hash of the key to assign</param>
    /// <param name="maxParallelism">the maximum supported parallelism, aka the number of key-groups.</param>
    /// <returns>the key-group to which the given key is assigned</returns>
    public static int ComputeKeyGroupForKeyHash(int keyHash, int maxParallelism)
    {
        int hash = MathUtils.MurmurHash(keyHash);
        // The hash is never negative, so both calculate the remainder. A division takes several nanoseconds,
        // and the default is a power of two.
        return MathUtils.IsPowerOf2(maxParallelism)
            ? hash & (maxParallelism - 1)
            : hash % maxParallelism;
    }

    /// <summary>
    /// Computes the range of key-groups that are assigned to a given operator under the given parallelism and
    /// maximum parallelism.
    ///
    /// <para>IMPORTANT: maxParallelism must be &lt;= short.MaxValue + 1 to avoid rounding problems in this
    /// method. If we ever want to go beyond this boundary, this method must perform arithmetic on long
    /// values.</para>
    /// </summary>
    /// <param name="maxParallelism">Maximal parallelism that the job was initially created with.</param>
    /// <param name="parallelism">The current parallelism under which the job runs. Must be &lt;=
    /// maxParallelism.</param>
    /// <param name="operatorIndex">index of a operatorIndex. 0 &lt;= operatorIndex &lt; parallelism.</param>
    /// <returns>the computed key-group range for the operator.</returns>
    public static KeyGroupRange ComputeKeyGroupRangeForOperatorIndex(
        int maxParallelism, int parallelism, int operatorIndex)
    {
        CheckParallelismPreconditions(parallelism);
        CheckParallelismPreconditions(maxParallelism);

        if (maxParallelism < parallelism)
        {
            throw new ArgumentException("Maximum parallelism must not be smaller than parallelism.");
        }

        int start = ((operatorIndex * maxParallelism) + parallelism - 1) / parallelism;
        int end = (((operatorIndex + 1) * maxParallelism) - 1) / parallelism;
        return new KeyGroupRange(start, end);
    }

    /// <summary>
    /// Computes the index of the operator to which a key-group belongs under the given parallelism and
    /// maximum parallelism.
    ///
    /// <para>IMPORTANT: maxParallelism must be &lt;= short.MaxValue + 1 to avoid rounding problems in this
    /// method. If we ever want to go beyond this boundary, this method must perform arithmetic on long
    /// values.</para>
    /// </summary>
    /// <param name="maxParallelism">Maximal parallelism that the job was initially created with. 0 &lt;
    /// parallelism &lt;= maxParallelism &lt;= short.MaxValue + 1 must hold.</param>
    /// <param name="parallelism">The current parallelism under which the job runs. Must be &lt;=
    /// maxParallelism.</param>
    /// <param name="keyGroupId">Id of a key-group. 0 &lt;= keyGroupID &lt; maxParallelism.</param>
    /// <returns>The index of the operator to which elements from the given key-group should be routed under
    /// the given parallelism and maxParallelism.</returns>
    public static int ComputeOperatorIndexForKeyGroup(int maxParallelism, int parallelism, int keyGroupId) =>
        keyGroupId * parallelism / maxParallelism;

    /// <summary>Computes a default maximum parallelism from the operator parallelism. This is used in case
    /// the user has not explicitly configured a maximum parallelism to still allow a certain degree of
    /// scale-up.</summary>
    /// <param name="operatorParallelism">the operator parallelism as basis for computation.</param>
    /// <returns>the computed default maximum parallelism.</returns>
    public static int ComputeDefaultMaxParallelism(int operatorParallelism)
    {
        CheckParallelismPreconditions(operatorParallelism);

        return Math.Min(
            Math.Max(
                MathUtils.RoundUpToPowerOfTwo(operatorParallelism + (operatorParallelism / 2)),
                DefaultLowerBoundMaxParallelism),
            UpperBoundMaxParallelism);
    }

    public static void CheckParallelismPreconditions(int parallelism)
    {
        if (parallelism is <= 0 or > UpperBoundMaxParallelism)
        {
            throw new ArgumentException("Operator parallelism not within bounds: " + parallelism);
        }
    }
}
