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

/// <summary>Tests for the <see cref="AscendingTimestampsWatermarks{T}"/> class.</summary>
public class AscendingTimestampsWatermarksTest
{
    [Fact]
    public void TestWatermarkBeforeRecords()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new AscendingTimestampsWatermarks<object>();

        watermarks.OnPeriodicEmit(output);

        Assert.Equal(long.MinValue, output.LastWatermark?.Timestamp);
    }

    [Fact]
    public void TestWatermarkAfterEvent()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new AscendingTimestampsWatermarks<object>();

        watermarks.OnEvent(new object(), 1337L, output);
        watermarks.OnPeriodicEmit(output);

        Assert.Equal(1336L, output.LastWatermark?.Timestamp);
    }

    [Fact]
    public void TestWatermarkAfterEventWithLowerTimestamp()
    {
        var output = new TestingWatermarkOutput();
        var watermarks = new AscendingTimestampsWatermarks<object>();

        watermarks.OnEvent(new object(), 12345L, output);
        watermarks.OnEvent(new object(), 12340L, output);
        watermarks.OnPeriodicEmit(output);

        Assert.Equal(12344L, output.LastWatermark?.Timestamp);
    }
}
