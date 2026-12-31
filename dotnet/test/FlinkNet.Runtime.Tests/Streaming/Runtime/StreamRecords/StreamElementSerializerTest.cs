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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Tests.Runtime.State.Heap;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.StreamRecords;

/// <summary>Tests for <see cref="StreamElementSerializer{T}"/>.</summary>
public class StreamElementSerializerTest
{
    [Fact]
    public void TestDeepDuplication()
    {
        var serializer1 = new ListSerializer<int>(new TestDuplicateSerializer());
        var streamRecSer = new StreamElementSerializer<IList<int>>(serializer1);

        Assert.Equal(serializer1, streamRecSer.ContainedTypeSerializer);

        var copy = (StreamElementSerializer<IList<int>>)streamRecSer.Duplicate();
        Assert.NotSame(streamRecSer, copy);
        Assert.NotSame(streamRecSer.ContainedTypeSerializer, copy.ContainedTypeSerializer);

        // a serializer without state can be shared
        var stateless = new StreamElementSerializer<long>(LongSerializer.Instance);
        Assert.Same(stateless, stateless.Duplicate());
    }

    [Fact]
    public void TestBasicProperties()
    {
        var streamRecSer = new StreamElementSerializer<long>(LongSerializer.Instance);

        Assert.False(streamRecSer.IsImmutableType);
        Assert.Equal(0L, streamRecSer.CreateInstance().AsRecord<long>().Value);
        Assert.Equal(-1, streamRecSer.Length);
    }

    [Fact]
    public void TestSerialization()
    {
        var serializer = new StreamElementSerializer<string>(StringSerializer.Instance);

        var withoutTimestamp = new StreamRecord<string>("test 1 2 分享基督耶穌的愛給們，開拓雙贏!");
        Assert.Equal(withoutTimestamp, SerializeAndDeserialize(withoutTimestamp, serializer));

        var withTimestamp = new StreamRecord<string>("one more test 拓 們 分", 77L);
        Assert.Equal(withTimestamp, SerializeAndDeserialize(withTimestamp, serializer));

        var negativeTimestamp = new StreamRecord<string>("他", long.MinValue);
        Assert.Equal(negativeTimestamp, SerializeAndDeserialize(negativeTimestamp, serializer));

        var positiveWatermark = new Watermark(13);
        Assert.Equal(positiveWatermark, SerializeAndDeserialize(positiveWatermark, serializer));

        var negativeWatermark = new Watermark(-4647654567676555876L);
        Assert.Equal(negativeWatermark, SerializeAndDeserialize(negativeWatermark, serializer));

        Watermark internalWatermark = new InternalWatermark(13, 10);
        Assert.Equal(internalWatermark, SerializeAndDeserialize(internalWatermark, serializer));

        var latencyMarker = new LatencyMarker(1735689600000, new OperatorID(-1, -1), 1);
        Assert.Equal(latencyMarker, SerializeAndDeserialize(latencyMarker, serializer));

        RecordAttributes recordAttributes = new RecordAttributesBuilder([]).SetBacklog(true).Build();
        Assert.Equal(recordAttributes, SerializeAndDeserialize(recordAttributes, serializer));
    }

    private static StreamElement SerializeAndDeserialize<T>(
        StreamElement record, StreamElementSerializer<T> serializer)
    {
        var output = new DataOutputSerializer(32);
        serializer.Serialize(record, output);

        // additional binary copy step
        var copyInput = new DataInputDeserializer(output.GetCopyOfBuffer());
        var copyOutput = new DataOutputSerializer(32);
        serializer.Copy(copyInput, copyOutput);

        return serializer.Deserialize(new DataInputDeserializer(copyOutput.GetCopyOfBuffer()));
    }

    /// <summary>Not in Java: the bytes of all kinds of elements, which must be the same in both
    /// languages.</summary>
    [Fact]
    public void TestFormat()
    {
        var serializer = new StreamElementSerializer<int>(IntSerializer.Instance);
        AssertBytes("00" + "0000000000000005" + "00000007", new StreamRecord<int>(7, 5));
        AssertBytes("01" + "00000007", new StreamRecord<int>(7));
        AssertBytes("02" + "FFFFFFFFFFFFFFFF", new Watermark(-1));
        AssertBytes("06" + "00000003" + "0000000000000009", new InternalWatermark(9, 3));
        AssertBytes("04" + "FFFFFFFF", WatermarkStatus.Idle);
        AssertBytes("04" + "00000000", WatermarkStatus.Active);
        AssertBytes(
            "03" + "0000000000000001" + "0000000000000002" + "0000000000000003" + "00000004",
            new LatencyMarker(1, new OperatorID(2, 3), 4));
        AssertBytes("05" + "01", new RecordAttributes(true));

        void AssertBytes(string expected, StreamElement element)
        {
            var output = new DataOutputSerializer(32);
            serializer.Serialize(element, output);
            Assert.Equal(expected, Convert.ToHexString(output.GetCopyOfBuffer()));
        }
    }

    /// <summary>Not in Java, where such a record keeps the timestamp of the reused one.</summary>
    [Fact]
    public void TestReuseOfRecordWithTimestamp()
    {
        var serializer = new StreamElementSerializer<int>(IntSerializer.Instance);
        var output = new DataOutputSerializer(32);
        serializer.Serialize(new StreamRecord<int>(7), output);
        var reuse = new StreamRecord<int>(1, 2);

        StreamElement element = serializer.Deserialize(
            reuse, new DataInputDeserializer(output.GetCopyOfBuffer()));

        Assert.Same(reuse, element);
        Assert.Equal(new StreamRecord<int>(7), element);
    }

    /// <summary>Not in Java.</summary>
    [Fact]
    public void TestInvalidElements()
    {
        var serializer = new StreamElementSerializer<int>(IntSerializer.Instance);
        var input = new DataInputDeserializer([9]);
        Assert.Contains(
            "found tag: 9", Assert.Throws<IOException>(() => serializer.Deserialize(input)).Message);
        Assert.Throws<ArgumentException>(
            () => serializer.Serialize(new StreamRecord<string>("a"), new DataOutputSerializer(8)));
        Assert.Throws<InvalidCastException>(() => serializer.Copy(new StreamRecord<string>("a")));
        Assert.Throws<ArgumentException>(() => new StreamElementSerializer<StreamElement>(serializer));
    }

    /// <summary>Not in Java: the general tests of a serializer.</summary>
    public class AllElements : SerializerTestBase<StreamElement>
    {
        protected override TypeSerializer<StreamElement> CreateSerializer() =>
            new StreamElementSerializer<IList<int>>(new ListSerializer<int>(IntSerializer.Instance));

        protected override int ExpectedLength => -1;

        protected override bool DeepEquals(StreamElement expected, StreamElement actual) =>
            expected is StreamRecord<IList<int>> record && actual is StreamRecord<IList<int>> actualRecord
                ? record.Value.SequenceEqual(actualRecord.Value)
                    && record.HasTimestamp == actualRecord.HasTimestamp
                    && record.Timestamp == actualRecord.Timestamp
                : expected.Equals(actual);

        protected override StreamElement[] GetTestData() =>
        [
            new StreamRecord<IList<int>>([1, 2], 5), new StreamRecord<IList<int>>([]),
            new StreamRecord<IList<int>>([3], long.MinValue), new Watermark(6), new InternalWatermark(7, 8),
            WatermarkStatus.Idle, WatermarkStatus.Active, new RecordAttributes(true),
            new RecordAttributes(false),
        ];
    }
}
