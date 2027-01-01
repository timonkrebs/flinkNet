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
using FlinkNet.Runtime.Source.Event;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using Xunit;

namespace FlinkNet.Tests.Runtime.Source.Event;

/// <summary>Not in Java: tests for the events between a source and its coordinator.</summary>
public class SourceEventsTest
{
    /// <summary>The sender and the receiver don't share the splits, although they are in the same
    /// process.</summary>
    [Fact]
    public void TestSplitsAreCopied()
    {
        var serializer = new MockSourceSplitSerializer();
        MockSourceSplit split = new MockSourceSplit(3, 1, 5).AddRecord(7);
        var addSplitEvent = new AddSplitEvent<MockSourceSplit>([split, new MockSourceSplit(4)], serializer);
        var registration =
            ReaderRegistrationEvent.CreateReaderRegistrationEvent(2, "host", [split], serializer);
        split.AddRecord(8);

        AssertCopied(addSplitEvent.GetSplits(serializer)[0]);
        AssertCopied(addSplitEvent.GetSplits(serializer)[0]);
        AssertCopied(Assert.Single(registration.GetSplits(serializer)));
        Assert.Equal(["3", "4"], addSplitEvent.GetSplits(serializer).Select(copy => copy.SplitId));
        Assert.Equal("AddSplitEvents[2 split(s)]", addSplitEvent.ToString());
        Assert.Equal((2, "host"), (registration.SubtaskId, registration.Location));
        Assert.Equal("ReaderRegistrationEvent[subtaskId = 2, location = host]", registration.ToString());
        Assert.Empty(new ReaderRegistrationEvent(2, "host").GetSplits(serializer));

        void AssertCopied(MockSourceSplit copy)
        {
            Assert.NotSame(split, copy);
            Assert.Equal(("3", 1), (copy.SplitId, copy.Index));
            Assert.Equal([7], copy.Records);
        }
    }

    /// <summary>A receiver with another version of the serializer has to know which version the splits
    /// have.</summary>
    [Fact]
    public void TestVersionOfSplits()
    {
        var addSplitEvent = new AddSplitEvent<MockSourceSplit>(
            [new MockSourceSplit(1)], new VersionedSerializer(5));
        var registration = ReaderRegistrationEvent.CreateReaderRegistrationEvent(
            2, "host", [new MockSourceSplit(1)], new VersionedSerializer(5));

        Assert.Equal("5", Assert.Single(addSplitEvent.GetSplits(new VersionedSerializer(6))).SplitId);
        Assert.Equal("5", Assert.Single(registration.GetSplits(new VersionedSerializer(6))).SplitId);
    }

    /// <summary>Only the coordinator's maximum for the watermarks may get lost, since it is sent again and
    /// again.</summary>
    [Fact]
    public void TestLossTolerance()
    {
        IOperatorEvent[] events =
        [
            new AddSplitEvent<MockSourceSplit>([], new MockSourceSplitSerializer()),
            new IsProcessingBacklogEvent(true),
            new NoMoreSplitsEvent(),
            new ReaderRegistrationEvent(1, "host"),
            new ReportedWatermarkEvent(1),
            new RequestSplitEvent(),
            new SourceEventWrapper(new MockSourceEvent()),
        ];

        Assert.All(events, @event => Assert.False(@event.IsLossTolerant));
        Assert.True(((IOperatorEvent)new WatermarkAlignmentEvent(1)).IsLossTolerant);
        Assert.Null(new RequestSplitEvent().HostName);
        Assert.Equal(new RequestSplitEvent("host"), new RequestSplitEvent("host"));
    }

    private sealed class MockSourceEvent : ISourceEvent;

    /// <summary>Reads splits whose id is the version with which they were written.</summary>
    private sealed class VersionedSerializer(int version) : ISimpleVersionedSerializer<MockSourceSplit>
    {
        public int Version => version;

        public byte[] Serialize(MockSourceSplit split) => [];

        public MockSourceSplit Deserialize(int storedVersion, byte[] serialized) => new(storedVersion);
    }
}
