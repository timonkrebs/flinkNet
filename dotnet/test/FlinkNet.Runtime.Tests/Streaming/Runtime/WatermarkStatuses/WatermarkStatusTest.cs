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

using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.WatermarkStatuses;

/// <summary>Tests for <see cref="WatermarkStatus"/>.</summary>
public class WatermarkStatusTest
{
    [Fact]
    public void TestIllegalCreationThrowsException()
    {
        Assert.Throws<ArgumentException>(() => new WatermarkStatus(32));
    }

    [Fact]
    public void TestEquals()
    {
        var idleStatus = new WatermarkStatus(WatermarkStatus.IdleStatus);
        var activeStatus = new WatermarkStatus(WatermarkStatus.ActiveStatus);

        Assert.Equal(WatermarkStatus.Idle, idleStatus);
        Assert.True(idleStatus.IsIdle);
        Assert.False(idleStatus.IsActive);

        Assert.Equal(WatermarkStatus.Active, activeStatus);
        Assert.True(activeStatus.IsActive);
        Assert.False(activeStatus.IsIdle);
    }

    [Fact]
    public void TestTypeCasting()
    {
        WatermarkStatus status = WatermarkStatus.Active;

        Assert.True(status.IsWatermarkStatus);
        Assert.False(status.IsRecord);
        Assert.False(status.IsWatermark);
        Assert.False(status.IsLatencyMarker);

        Assert.Throws<InvalidCastException>(status.AsWatermark);
        Assert.Throws<InvalidCastException>(status.AsRecord<string>);
        Assert.Throws<InvalidCastException>(status.AsLatencyMarker);
    }
}
