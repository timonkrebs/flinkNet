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

namespace FlinkNet.Api.Connector.Source;

/// <summary>
/// A container class hosting the information of an <see cref="ISourceReader{T, TSplit}"/>.
///
/// <para>The splits reported on registration can only be provided when the source implements
/// <see cref="ISupportsSplitReassignmentOnRecovery"/>.</para>
/// </summary>
[Public]
public sealed class ReaderInfo : IEquatable<ReaderInfo>
{
    private readonly ISourceSplit[] _reportedSplitsOnRegistration;

    public ReaderInfo(int subtaskId, string location)
        : this(subtaskId, location, [])
    {
    }

    private ReaderInfo(int subtaskId, string location, ISourceSplit[] splits)
    {
        SubtaskId = subtaskId;
        Location = location;
        _reportedSplitsOnRegistration = splits;
    }

    public static ReaderInfo CreateReaderInfo<TSplit>(int subtaskId, string location, IList<TSplit> splits)
        where TSplit : ISourceSplit =>
        new(subtaskId, location, splits.Cast<ISourceSplit>().ToArray());

    public IList<TSplit> GetReportedSplitsOnRegistration<TSplit>()
        where TSplit : ISourceSplit =>
        _reportedSplitsOnRegistration.Cast<TSplit>().ToList();

    /// <summary>The ID of the subtask that runs the source reader.</summary>
    public int SubtaskId { get; }

    /// <summary>The location of the subtask that runs this source reader.</summary>
    public string Location { get; }

    public bool Equals(ReaderInfo? other) =>
        other is not null
            && SubtaskId == other.SubtaskId
            && Location == other.Location
            && _reportedSplitsOnRegistration.SequenceEqual(other._reportedSplitsOnRegistration);

    public override bool Equals(object? obj) => Equals(obj as ReaderInfo);

    public override int GetHashCode()
    {
        var hash = default(HashCode);
        hash.Add(SubtaskId);
        hash.Add(Location);
        foreach (ISourceSplit split in _reportedSplitsOnRegistration)
        {
            hash.Add(split);
        }
        return hash.ToHashCode();
    }
}
