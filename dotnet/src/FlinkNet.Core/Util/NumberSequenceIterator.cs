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

namespace FlinkNet.Util;

/// <summary>
/// The <see cref="NumberSequenceIterator"/> is an iterator that returns a sequence of numbers (as
/// <c>long</c>s). The iterator is splittable (as defined by <see cref="SplittableIterator{T}"/>), i.e., it
/// can be divided into multiple iterators that each return a subsequence of the number sequence.
///
/// <para>PORT NOTE: a sequence can end at <see cref="long.MaxValue"/> and contain all <c>long</c>s. In Java,
/// numbers overflow there: the iterator does not end after <c>Long.MAX_VALUE</c>, some splits of such a
/// sequence start at <c>Long.MIN_VALUE</c>, and each split of all <c>long</c>s is the whole sequence. Java
/// also cannot split an iterator into one part after its end, and the maximum number of splits is only exact
/// there for small numbers.</para>
/// </summary>
[Public]
public class NumberSequenceIterator : SplittableIterator<long>
{
    private readonly long _to;

    private long _from;

    // Whether all numbers have been returned. Without this, the number after long.MaxValue would be needed.
    private bool _isFinished;

    private long _current;

    /// <summary>
    /// Creates a new splittable iterator, returning the range [from, to]. Both boundaries of the interval are
    /// inclusive.
    /// </summary>
    /// <param name="from">The first number returned by the iterator.</param>
    /// <param name="to">The last number returned by the iterator.</param>
    public NumberSequenceIterator(long from, long to)
    {
        if (from > to)
        {
            throw new ArgumentException("The 'to' value must not be smaller than the 'from' value.");
        }
        _from = from;
        _to = to;
    }

    // An iterator that can be empty. Then, "from" is the number after "to".
    private NumberSequenceIterator(Int128 from, Int128 to)
    {
        _isFinished = from > to;
        _from = _isFinished ? 0 : (long)from;
        _to = (long)to;
    }

    /// <summary>
    /// The first of the numbers that have not been returned yet. If all have been returned, this is the
    /// number after <see cref="To"/>.
    ///
    /// <para>PORT NOTE: Java calls this <c>getCurrent()</c>. In .NET, <see cref="Current"/> is the number
    /// that has been returned last.</para>
    /// </summary>
    /// <exception cref="OverflowException">Thrown if all numbers up to <see cref="long.MaxValue"/> have been
    /// returned.</exception>
    public long From => _isFinished ? checked(_to + 1) : _from;

    /// <summary>The last number returned by the iterator.</summary>
    public long To => _to;

    /// <summary>Whether there are numbers that have not been returned yet.</summary>
    public bool HasNext => !_isFinished;

    /// <inheritdoc/>
    public override long Current => _current;

    /// <inheritdoc/>
    public override bool MoveNext()
    {
        if (_isFinished)
        {
            return false;
        }
        _current = _from;
        if (_from == _to)
        {
            _isFinished = true;
        }
        else
        {
            _from++;
        }
        return true;
    }

    /// <inheritdoc/>
    public override NumberSequenceIterator[] Split(int numPartitions)
    {
        if (numPartitions < 1)
        {
            throw new ArgumentException("The number of partitions must be at least 1.");
        }

        (Int128 numbersPerSplit, Int128 numWithExtra) = Int128.DivRem(NumRemaining, numPartitions);
        var splits = new NumberSequenceIterator[numPartitions];
        Int128 from = _to - NumRemaining + 1;
        for (int i = 0; i < splits.Length; i++)
        {
            // the first splits get one of the numbers that are left over
            Int128 next = from + numbersPerSplit + (i < numWithExtra ? 1 : 0);
            splits[i] = new NumberSequenceIterator(from, next - 1);
            from = next;
        }
        return splits;
    }

    /// <inheritdoc/>
    public override int MaximumNumberOfSplits => (int)Int128.Min(NumRemaining, int.MaxValue);

    // This can be more than a long can hold.
    private Int128 NumRemaining => _isFinished ? 0 : (Int128)_to - _from + 1;
}
