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
using FlinkNet.Annotations;

namespace FlinkNet.Util;

/// <summary>
/// Abstract base class for iterators that can split themselves into multiple disjoint iterators. The union
/// of these iterators returns the original iterator values.
///
/// <para>PORT NOTE: Java's <c>Iterator</c> becomes an <see cref="IEnumerator{T}"/>.</para>
/// </summary>
/// <typeparam name="T">The type of elements returned by the iterator.</typeparam>
[Public]
public abstract class SplittableIterator<T> : IEnumerator<T>
{
    /// <inheritdoc/>
    public abstract T Current { get; }

    object? IEnumerator.Current => Current;

    /// <inheritdoc/>
    public abstract bool MoveNext();

    /// <summary>
    /// Splits this iterator into a number of disjoint iterators. The union of these iterators returns the
    /// original iterator values.
    /// </summary>
    /// <param name="numPartitions">The number of iterators to split into.</param>
    /// <returns>An array with the split iterators.</returns>
    public abstract IEnumerator<T>[] Split(int numPartitions);

    /// <summary>
    /// Splits this iterator into <i>n</i> partitions and returns the <i>i-th</i> partition out of those.
    /// </summary>
    /// <param name="num">The partition to return (<i>i</i>).</param>
    /// <param name="numPartitions">The number of partitions to split into (<i>n</i>).</param>
    /// <returns>The iterator for the partition.</returns>
    public virtual IEnumerator<T> GetSplit(int num, int numPartitions)
    {
        if (numPartitions < 1 || num < 0 || num >= numPartitions)
        {
            throw new ArgumentException($"There is no partition {num} of {numPartitions}.");
        }
        return Split(numPartitions)[num];
    }

    /// <summary>The maximum number of splits into which this iterator can be split up.</summary>
    public abstract int MaximumNumberOfSplits { get; }

    /// <summary>Not supported.</summary>
    public virtual void Reset() => throw new NotSupportedException();

    /// <inheritdoc/>
    public void Dispose()
    {
        Dispose(true);
        GC.SuppressFinalize(this);
    }

    /// <summary>Releases the resources of this iterator. By default, there are none.</summary>
    protected virtual void Dispose(bool disposing)
    {
    }
}
