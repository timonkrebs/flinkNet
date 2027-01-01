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
/// A source event that adds splits to a source reader.
/// </summary>
/// <typeparam name="TSplit">the type of splits.</typeparam>
public class AddSplitEvent<TSplit> : IOperatorEvent
    where TSplit : ISourceSplit
{
    private readonly int _serializerVersion;

    private readonly byte[][] _splits;

    public AddSplitEvent(IEnumerable<TSplit> splits, ISimpleVersionedSerializer<TSplit> splitSerializer)
    {
        _serializerVersion = splitSerializer.Version;
        _splits = [.. splits.Select(splitSerializer.Serialize)];
    }

    /// <summary>Returns new copies of the splits.</summary>
    public List<TSplit> GetSplits(ISimpleVersionedSerializer<TSplit> splitSerializer) =>
        [.. _splits.Select(split => splitSerializer.Deserialize(_serializerVersion, split))];

    public override string ToString() => $"AddSplitEvents[{_splits.Length} split(s)]";
}
