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

using FlinkNet.Runtime.JobGraphs;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.StreamRecords;

/// <summary>Tests for the elements of a stream that Java only tests together with the tasks.</summary>
public class StreamElementTest
{
    [Fact]
    public void TestWatermarks()
    {
        var watermark = new Watermark(5);
        var internalWatermark = new InternalWatermark(5, 1);
        Assert.True(internalWatermark.IsWatermark);
        Assert.Same(internalWatermark, internalWatermark.AsWatermark());
        Assert.NotEqual(watermark, internalWatermark);
        Assert.NotEqual(internalWatermark, watermark);
        Assert.NotEqual(internalWatermark, new InternalWatermark(5, 2));
        Assert.Equal(internalWatermark, new InternalWatermark(5, 1));
        Assert.Equal(internalWatermark.GetHashCode(), new InternalWatermark(5, 1).GetHashCode());
        Assert.Equal("Watermark @ 5", watermark.ToString());
        Assert.Equal("InternalWatermark @ 5 1", internalWatermark.ToString());
        Assert.Equal(long.MaxValue, Watermark.MaxWatermark.Timestamp);
        Assert.Equal(long.MinValue, Watermark.Uninitialized.Timestamp);
    }

    [Fact]
    public void TestLatencyMarker()
    {
        var id = new OperatorID(1, 2);
        var marker = new LatencyMarker(3, id, 4);
        Assert.True(marker.IsLatencyMarker);
        Assert.Equal(marker, new LatencyMarker(3, new OperatorID(1, 2), 4));
        Assert.Equal(marker.GetHashCode(), new LatencyMarker(3, new OperatorID(1, 2), 4).GetHashCode());
        Assert.NotEqual(marker, new LatencyMarker(2, id, 4));
        Assert.NotEqual(marker, new LatencyMarker(3, new OperatorID(2, 1), 4));
        Assert.NotEqual(marker, new LatencyMarker(3, id, 5));
        Assert.Equal($"LatencyMarker{{markedTime=3, operatorId={id}, subtaskIndex=4}}", marker.ToString());
        Assert.Equal(id, OperatorID.FromJobVertexID(new JobVertexID(1, 2)));
    }

    [Fact]
    public void TestRecordAttributes()
    {
        var backlog = new RecordAttributes(true);
        var noBacklog = new RecordAttributes(false);
        Assert.True(backlog.IsRecordAttributes);
        Assert.NotEqual(backlog, noBacklog);
        Assert.Equal(noBacklog, RecordAttributes.EmptyRecordAttributes);
        Assert.Equal("RecordAttributes{backlog=true}", backlog.ToString());

        // by default, one input with a backlog is enough
        Assert.Equal(backlog, new RecordAttributesBuilder([noBacklog, backlog]).Build());
        Assert.Equal(noBacklog, new RecordAttributesBuilder([noBacklog, noBacklog]).Build());
        Assert.Equal(noBacklog, new RecordAttributesBuilder([backlog]).SetBacklog(false).Build());
    }
}
