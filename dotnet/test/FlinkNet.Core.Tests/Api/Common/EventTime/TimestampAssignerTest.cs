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
using FlinkNet.Util.Clocks;
using Xunit;

namespace FlinkNet.Tests.Api.Common.EventTime;

/// <summary>Tests for the implementations of <see cref="ITimestampAssigner{T}"/>.</summary>
public class TimestampAssignerTest
{
    [Fact]
    public void TestRecordTimestamp()
    {
        var assigner = new RecordTimestampAssigner<string>();

        Assert.Equal(13, assigner.ExtractTimestamp("a", 13));
        Assert.Equal(long.MinValue, assigner.ExtractTimestamp("a", TimestampAssigner.NoTimestamp));
    }

    [Fact]
    public void TestIngestionTime()
    {
        var assigner = new IngestionTimeAssigner<string>();

        long before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        long timestamp = assigner.ExtractTimestamp("a", 13);

        Assert.InRange(timestamp, before, before + 60_000);
    }

    /// <summary>The timestamps do not go back if the clock of the machine does.</summary>
    [Fact]
    public void TestIngestionTimeAfterClockWentBack()
    {
        var clock = new ManualClock(5_000_000);
        var assigner = new IngestionTimeAssigner<string>(clock);

        Assert.Equal(5, assigner.ExtractTimestamp("a", 13));
        clock.AdvanceTime(TimeSpan.FromMilliseconds(-3));
        Assert.Equal(5, assigner.ExtractTimestamp("b", 13));
        clock.AdvanceTime(TimeSpan.FromMilliseconds(4));
        Assert.Equal(6, assigner.ExtractTimestamp("c", 13));
    }
}
