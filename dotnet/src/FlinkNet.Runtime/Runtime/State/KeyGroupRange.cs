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

/// <summary>
/// This class defines a range of key-group indexes. Key-groups are the granularity into which the keyspace of
/// a job is partitioned for keyed state-handling in state backends. The boundaries of the range are
/// inclusive.
/// </summary>
public sealed record KeyGroupRange : IKeyGroupsList
{
    /// <summary>The empty key-group</summary>
    public static readonly KeyGroupRange EmptyKeyGroupRange = new();

    /// <summary>Empty KeyGroup Constructor</summary>
    private KeyGroupRange()
    {
        StartKeyGroup = 0;
        EndKeyGroup = -1;
    }

    /// <summary>Defines the range [startKeyGroup, endKeyGroup]</summary>
    /// <param name="startKeyGroup">start of the range (inclusive)</param>
    /// <param name="endKeyGroup">end of the range (inclusive)</param>
    public KeyGroupRange(int startKeyGroup, int endKeyGroup)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(startKeyGroup);
        ArgumentOutOfRangeException.ThrowIfLessThan(endKeyGroup, startKeyGroup);
        StartKeyGroup = startKeyGroup;
        EndKeyGroup = endKeyGroup;
        if (NumberOfKeyGroups < 0)
        {
            throw new ArgumentException("Potential overflow detected.");
        }
    }

    /// <summary>The first key-group in the range.</summary>
    public int StartKeyGroup { get; }

    /// <summary>The last key-group in the range.</summary>
    public int EndKeyGroup { get; }

    /// <summary>Checks whether or not a single key-group is contained in the range.</summary>
    /// <param name="keyGroupId">Key-group to check for inclusion.</param>
    /// <returns>True, only if the key-group is in the range.</returns>
    public bool Contains(int keyGroupId) => keyGroupId >= StartKeyGroup && keyGroupId <= EndKeyGroup;

    /// <summary>Create a range that represent the intersection between this range and the given
    /// range.</summary>
    /// <param name="other">A KeyGroupRange to intersect.</param>
    /// <returns>Key-group range that is the intersection between this and the given key-group
    /// range.</returns>
    public KeyGroupRange GetIntersection(KeyGroupRange other) =>
        Of(Math.Max(StartKeyGroup, other.StartKeyGroup), Math.Min(EndKeyGroup, other.EndKeyGroup));

    /// <summary>The number of key-groups in the range</summary>
    public int NumberOfKeyGroups => 1 + EndKeyGroup - StartKeyGroup;

    /// <inheritdoc/>
    /// <remarks>PORT NOTE: for the index after the last one, Java returns a key group that is not in the
    /// range.</remarks>
    /// <exception cref="ArgumentOutOfRangeException">If the range has fewer key groups.</exception>
    public int GetKeyGroupId(int idx)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(idx);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(idx, NumberOfKeyGroups);
        return StartKeyGroup + idx;
    }

    public override string ToString() =>
        $"KeyGroupRange{{startKeyGroup={StartKeyGroup}, endKeyGroup={EndKeyGroup}}}";

    public string PrettyPrintInterval() => $"[{StartKeyGroup}, {EndKeyGroup}]";

    public IEnumerator<int> GetEnumerator() =>
        Enumerable.Range(StartKeyGroup, NumberOfKeyGroups).GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    /// <summary>Factory method that also handles creation of empty key-groups.</summary>
    /// <param name="startKeyGroup">start of the range (inclusive)</param>
    /// <param name="endKeyGroup">end of the range (inclusive)</param>
    /// <returns>the key-group from start to end or an empty key-group range.</returns>
    public static KeyGroupRange Of(int startKeyGroup, int endKeyGroup) =>
        startKeyGroup <= endKeyGroup ? new KeyGroupRange(startKeyGroup, endKeyGroup) : EmptyKeyGroupRange;
}
