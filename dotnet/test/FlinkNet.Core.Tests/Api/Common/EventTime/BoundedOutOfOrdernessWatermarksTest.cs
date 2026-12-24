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

using FlinkNet.Api.Common.EventTime;
using Xunit;

namespace FlinkNet.Tests.Api.Common.EventTime;

/// <summary>Tests for the <see cref="BoundedOutOfOrdernessWatermarks{T}"/> class.</summary>
public class BoundedOutOfOrdernessWatermarksTest
{
    [Fact]
    public void TestWatermarkBeforeRecords()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new BoundedOutOfOrdernessWatermarks<object>(TimeSpan.FromMilliseconds(10));

        watermarks.OnPeriodicEmit(output);

        Assert.NotNull(output.LastWatermark);
        Assert.Equal(long.MinValue, output.LastWatermark.Timestamp);
    }

    [Fact]
    public void TestWatermarkAfterEvent()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new BoundedOutOfOrdernessWatermarks<object>(TimeSpan.FromMilliseconds(10));

        watermarks.OnEvent(new object(), 1337L, output);
        watermarks.OnPeriodicEmit(output);

        Assert.Equal(1326L, output.LastWatermark?.Timestamp);
    }

    [Fact]
    public void TestWatermarkAfterNonMonotonousEvents()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new BoundedOutOfOrdernessWatermarks<object>(TimeSpan.FromMilliseconds(10));

        watermarks.OnEvent(new object(), 12345L, output);
        watermarks.OnEvent(new object(), 12300L, output);
        watermarks.OnEvent(new object(), 12340L, output);
        watermarks.OnEvent(new object(), 12280L, output);
        watermarks.OnPeriodicEmit(output);

        Assert.Equal(12334L, output.LastWatermark?.Timestamp);
    }

    [Fact]
    public void TestRepeatedProbe()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new BoundedOutOfOrdernessWatermarks<object>(TimeSpan.FromMilliseconds(10));

        watermarks.OnEvent(new object(), 723456L, new TestingWatermarkOutput());
        watermarks.OnPeriodicEmit(new TestingWatermarkOutput());

        watermarks.OnPeriodicEmit(output);

        Assert.Equal(723445L, output.LastWatermark?.Timestamp);
    }

    /// <summary>The generator emits a watermark periodically, and never for a single event.</summary>
    [Fact]
    public void TestEventsDoNotEmit()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new BoundedOutOfOrdernessWatermarks<object>(TimeSpan.FromMilliseconds(10));

        watermarks.OnEvent(new object(), 1337L, output);

        Assert.Empty(output.Calls);
    }

    [Fact]
    public void TestNegativeBound()
    {
        var e = Assert.Throws<ArgumentException>(
            () => new BoundedOutOfOrdernessWatermarks<object>(TimeSpan.FromTicks(-1)));
        Assert.StartsWith("maxOutOfOrderness cannot be negative", e.Message);
    }

    [Theory]
    [InlineData(long.MinValue)]
    [InlineData(long.MaxValue)]
    public void TestNoOverflow(long timestamp)
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new BoundedOutOfOrdernessWatermarks<object>(TimeSpan.MaxValue);

        watermarks.OnEvent(new object(), timestamp, output);
        watermarks.OnPeriodicEmit(output);

        long bound = TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerMillisecond;
        long expected = timestamp == long.MinValue ? long.MinValue : timestamp - bound - 1;
        Assert.Equal(expected, output.LastWatermark?.Timestamp);
    }
}
