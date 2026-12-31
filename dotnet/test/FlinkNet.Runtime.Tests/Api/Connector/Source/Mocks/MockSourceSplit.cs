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

using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using FlinkNet.Api.Connector.Source;

namespace FlinkNet.Tests.Api.Connector.Source.Mocks;

/// <summary>Simple Mock SourceSplit for unit test. The implementation of this class is just an in-memory
/// queue. The values are integers and each value has an associated index which is its position in the queue
/// over the entire life cycle of the split. For example, a value with index K means it is the K-th element
/// that was polled out of the queue since the creation of this split.</summary>
/// <param name="id">The number of the split.</param>
/// <param name="startingIndex">The index of the first record.</param>
/// <param name="endIndex">The index at which the split ends.</param>
public sealed class MockSourceSplit(int id, int startingIndex = 0, int endIndex = int.MaxValue)
    : ISourceSplit, IEquatable<MockSourceSplit>
{
    private readonly ConcurrentQueue<int> _records = new();

    public int Id => id;

    public string SplitId => id.ToString(CultureInfo.InvariantCulture);

    public int Index { get; private set; } = startingIndex;

    public int EndIndex => endIndex;

    public IReadOnlyCollection<int> Records => _records;

    public bool IsAvailable => !IsFinished && !_records.IsEmpty;

    public bool IsFinished => Index == endIndex;

    /// <summary>Get the next element.</summary>
    public bool TryGetNext(out int record)
    {
        if (!_records.TryDequeue(out record))
        {
            return false;
        }

        Index++;
        return true;
    }

    /// <summary>Add a record to this split.</summary>
    public MockSourceSplit AddRecord(int record)
    {
        _records.Enqueue(record);
        return this;
    }

    public bool Equals([NotNullWhen(true)] MockSourceSplit? other) =>
        other is not null
        && id == other.Id
        && Index == other.Index
        && endIndex == other.EndIndex
        && _records.SequenceEqual(other._records);

    public override bool Equals(object? obj) => Equals(obj as MockSourceSplit);

    public override int GetHashCode() => id;

    public override string ToString() =>
        $"MockSourceSplit(id={id}, num_records={_records.Count}, endIndex={endIndex}, currentIndex={Index})";
}
