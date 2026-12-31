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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Core.Io;
using FlinkNet.Runtime.Operators.Coordination;

namespace FlinkNet.Runtime.Source.Event;

/// <summary>
/// The SourceOperator should always send the ReaderRegistrationEvent with the restored splits. But it will
/// not add the splits to readers if <see cref="ISupportsSplitReassignmentOnRecovery"/> is implemented.
/// </summary>
public class ReaderRegistrationEvent : IOperatorEvent
{
    private readonly byte[][] _splits;

    public ReaderRegistrationEvent(int subtaskId, string location)
        : this(subtaskId, location, [])
    {
    }

    private ReaderRegistrationEvent(int subtaskId, string location, byte[][] splits)
    {
        SubtaskId = subtaskId;
        Location = location;
        _splits = splits;
    }

    public static ReaderRegistrationEvent CreateReaderRegistrationEvent<TSplit>(
        int subtaskId,
        string location,
        IEnumerable<TSplit> splits,
        ISimpleVersionedSerializer<TSplit> splitSerializer)
        where TSplit : ISourceSplit =>
        new(subtaskId, location, [.. splits.Select(splitSerializer.Serialize)]);

    /// <summary>Returns new copies of the splits that the reader had when its state was saved.</summary>
    public List<TSplit> GetSplits<TSplit>(ISimpleVersionedSerializer<TSplit> splitSerializer)
        where TSplit : ISourceSplit =>
        [.. _splits.Select(split => splitSerializer.Deserialize(splitSerializer.Version, split))];

    public int SubtaskId { get; }

    public string Location { get; }

    public override string ToString() =>
        $"ReaderRegistrationEvent[subtaskId = {SubtaskId}, location = {Location}]";
}
