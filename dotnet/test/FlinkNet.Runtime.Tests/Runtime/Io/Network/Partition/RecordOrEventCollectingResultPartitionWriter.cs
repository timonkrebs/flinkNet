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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Tests.Runtime.Io.Network.Partition;

/// <summary>A partition that collects the records and events that are sent to it.</summary>
/// <param name="output">Gets the elements.</param>
/// <param name="serializer">Reads the serialized elements.</param>
/// <param name="collectNetworkEvents">Whether events are collected, too.</param>
public class RecordOrEventCollectingResultPartitionWriter(
    ICollection<object> output, TypeSerializer<StreamElement> serializer, bool collectNetworkEvents = true)
    : MockResultPartitionWriter
{
    public override void EmitRecord(ReadOnlySpan<byte> record, int targetSubpartition) =>
        BroadcastRecord(record);

    public override void BroadcastRecord(ReadOnlySpan<byte> record)
    {
        // the length of the record comes first
        output.Add(serializer.Deserialize(new DataInputDeserializer(record[4..].ToArray())));
    }

    public override void BroadcastEvent(AbstractEvent @event, bool isPriorityEvent)
    {
        if (collectNetworkEvents)
        {
            output.Add(@event);
        }
    }

    public override void NotifyEndOfData(StopMode mode) => BroadcastEvent(new EndOfData(mode), false);
}
