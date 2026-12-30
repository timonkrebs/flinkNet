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

namespace FlinkNet.Runtime.State;

/// <summary>This class combines a key-group range with offsets that correspond to the key-groups in the
/// range.</summary>
public sealed class KeyGroupRangeOffsets : IEnumerable<(int KeyGroup, long Offset)>
{
    /// <summary>Creates the exception for a key group that is not in the range.
    ///
    /// <para>PORT NOTE: Java's message blames the <c>hashCode</c> of the key. The port computes the hash code
    /// itself.</para></summary>
    internal static ArgumentException NewIllegalKeyGroupException(
        int keyGroup, KeyGroupRange keyGroupRange) =>
        new($"Key group {keyGroup} is not in {keyGroupRange}. Unless you're directly using low level state "
            + "access APIs, this is most likely caused by a key that has changed after its record was sent "
            + "to this instance of the operator.");

    /// <summary>the aligned array of offsets for the key-groups</summary>
    private readonly long[] _offsets;

    /// <summary>Creates key-group range with offsets from the given key-group range. The order of given
    /// offsets must be aligned with respect to the key-groups in the range.</summary>
    /// <param name="keyGroupRange">The range of key-groups.</param>
    /// <param name="offsets">The aligned array of offsets for the given key-groups.</param>
    public KeyGroupRangeOffsets(KeyGroupRange keyGroupRange, long[] offsets)
    {
        ArgumentNullException.ThrowIfNull(keyGroupRange);
        ArgumentNullException.ThrowIfNull(offsets);
        ArgumentOutOfRangeException.ThrowIfNotEqual(offsets.Length, keyGroupRange.NumberOfKeyGroups);
        KeyGroupRange = keyGroupRange;
        _offsets = offsets;
    }

    /// <summary>Creates key-group range with offsets from the given start key-group to end key-group. The
    /// order of given offsets must be aligned with respect to the key-groups in the range.</summary>
    /// <param name="rangeStart">Start key-group of the range (inclusive)</param>
    /// <param name="rangeEnd">End key-group of the range (inclusive)</param>
    /// <param name="offsets">The aligned array of offsets for the given key-groups.</param>
    public KeyGroupRangeOffsets(int rangeStart, int rangeEnd, long[] offsets)
        : this(KeyGroupRange.Of(rangeStart, rangeEnd), offsets)
    {
    }

    /// <summary>Creates key-group range with offsets from the given start key-group to end key-group. All
    /// offsets are initially zero.</summary>
    /// <param name="rangeStart">Start key-group of the range (inclusive)</param>
    /// <param name="rangeEnd">End key-group of the range (inclusive)</param>
    public KeyGroupRangeOffsets(int rangeStart, int rangeEnd)
        : this(KeyGroupRange.Of(rangeStart, rangeEnd))
    {
    }

    /// <summary>Creates key-group range with offsets for the given key-group range, where all offsets are
    /// initially zero.</summary>
    /// <param name="keyGroupRange">The range of key-groups.</param>
    public KeyGroupRangeOffsets(KeyGroupRange keyGroupRange)
        : this(keyGroupRange, new long[keyGroupRange.NumberOfKeyGroups])
    {
    }

    /// <summary>the range of key-groups</summary>
    public KeyGroupRange KeyGroupRange { get; }

    /// <summary>Returns the offset for the given key-group. The key-group must be contained in the
    /// range.</summary>
    /// <param name="keyGroup">Key-group for which we query the offset. Key-group must be contained in the
    /// range.</param>
    /// <returns>The offset for the given key-group which must be contained in the range.</returns>
    public long GetKeyGroupOffset(int keyGroup) => _offsets[ComputeKeyGroupIndex(keyGroup)];

    /// <summary>Sets the offset for the given key-group. The key-group must be contained in the
    /// range.</summary>
    /// <param name="keyGroup">Key-group for which we set the offset. Must be contained in the range.</param>
    /// <param name="offset">Offset for the key-group.</param>
    public void SetKeyGroupOffset(int keyGroup, long offset) =>
        _offsets[ComputeKeyGroupIndex(keyGroup)] = offset;

    /// <summary>Returns a key-group range with offsets which is the intersection of the internal key-group
    /// range with the given key-group range.</summary>
    /// <param name="keyGroupRange">Key-group range to intersect with the internal key-group range.</param>
    /// <returns>The key-group range with offsets for the intersection of the internal key-group range with
    /// the given key-group range.</returns>
    public KeyGroupRangeOffsets GetIntersection(KeyGroupRange keyGroupRange)
    {
        ArgumentNullException.ThrowIfNull(keyGroupRange);
        KeyGroupRange intersection = KeyGroupRange.GetIntersection(keyGroupRange);
        long[] subOffsets = intersection.NumberOfKeyGroups == 0
            ? []
            : _offsets.AsSpan(
                ComputeKeyGroupIndex(intersection.StartKeyGroup), intersection.NumberOfKeyGroups).ToArray();
        return new KeyGroupRangeOffsets(intersection, subOffsets);
    }

    public IEnumerator<(int KeyGroup, long Offset)> GetEnumerator() =>
        KeyGroupRange.Zip(_offsets).GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    private int ComputeKeyGroupIndex(int keyGroup)
    {
        int idx = keyGroup - KeyGroupRange.StartKeyGroup;
        return idx >= 0 && idx < _offsets.Length
            ? idx
            : throw NewIllegalKeyGroupException(keyGroup, KeyGroupRange);
    }

    public override bool Equals(object? obj) =>
        obj is KeyGroupRangeOffsets that
            && KeyGroupRange == that.KeyGroupRange
            && _offsets.AsSpan().SequenceEqual(that._offsets);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(KeyGroupRange);
        foreach (long offset in _offsets)
        {
            hash.Add(offset);
        }
        return hash.ToHashCode();
    }

    public override string ToString() =>
        $"KeyGroupRangeOffsets{{keyGroupRange={KeyGroupRange}"
            + (_offsets.Length > 10 ? "" : $", offsets=[{string.Join(", ", _offsets)}]")
            + "}";
}
