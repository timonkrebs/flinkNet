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

namespace FlinkNet.Runtime.State;

/// <summary>
/// This interface works similar to <see cref="IComparer{T}"/> and is used to prioritize between two objects.
/// The main difference between this interface and <see cref="IComparer{T}"/> is it is not require to follow
/// the usual contract between that <see cref="IComparer{T}.Compare"/> and
/// <see cref="object.Equals(object)"/>. The contract of this interface is: When two objects are equal, they
/// indicate the same priority, but indicating the same priority does not require that both objects are equal.
/// </summary>
/// <typeparam name="T">type of the compared objects.</typeparam>
public interface IPriorityComparator<in T>
{
    /// <summary>
    /// Compares two objects for priority. Returns a negative integer, zero, or a positive integer as the
    /// first argument has lower, equal to, or higher priority than the second.
    /// </summary>
    /// <param name="left">left operand in the comparison by priority.</param>
    /// <param name="right">left operand in the comparison by priority.</param>
    /// <returns>a negative integer, zero, or a positive integer as the first argument has lower, equal to, or
    /// higher priority than the second.</returns>
    int ComparePriority(T left, T right);
}

/// <summary>Creates instances of <see cref="IPriorityComparator{T}"/>.</summary>
public static class PriorityComparator
{
    /// <summary>Returns the comparator for objects that can be compared by priority themselves.</summary>
    public static IPriorityComparator<T> ForPriorityComparableObjects<T>()
        where T : IPriorityComparable<T> =>
        PriorityComparableObjectsComparator<T>.Instance;

    private sealed class PriorityComparableObjectsComparator<T> : IPriorityComparator<T>
        where T : IPriorityComparable<T>
    {
        public static readonly PriorityComparableObjectsComparator<T> Instance = new();

        public int ComparePriority(T left, T right) => left.ComparePriorityTo(right);
    }
}
