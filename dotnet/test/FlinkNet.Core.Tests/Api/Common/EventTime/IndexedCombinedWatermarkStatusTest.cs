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

/// <summary>Tests for the <see cref="IndexedCombinedWatermarkStatus"/> class.</summary>
public class IndexedCombinedWatermarkStatusTest
{
    [Fact]
    public void TestMinimumOfActiveInputs()
    {
        IndexedCombinedWatermarkStatus status = IndexedCombinedWatermarkStatus.ForInputsCount(2);
        Assert.Equal(long.MinValue, status.CombinedWatermark);
        Assert.False(status.IsIdle);

        Assert.False(status.UpdateWatermark(0, 5));
        Assert.Equal(long.MinValue, status.CombinedWatermark);
        Assert.True(status.UpdateWatermark(1, 3));
        Assert.Equal(3, status.CombinedWatermark);
        Assert.True(status.UpdateWatermark(1, 9));
        Assert.Equal(5, status.CombinedWatermark);

        // a watermark cannot go back
        Assert.False(status.UpdateWatermark(0, 4));
        Assert.Equal(5, status.CombinedWatermark);
    }

    [Fact]
    public void TestIdleInputs()
    {
        IndexedCombinedWatermarkStatus status = IndexedCombinedWatermarkStatus.ForInputsCount(2);
        status.UpdateWatermark(0, 5);
        status.UpdateWatermark(1, 3);

        // the other input decides
        Assert.True(status.UpdateStatus(1, true));
        Assert.Equal(5, status.CombinedWatermark);
        Assert.False(status.IsIdle);

        Assert.False(status.UpdateStatus(0, true));
        Assert.True(status.IsIdle);

        // a watermark makes the input active again, even if it does not advance
        Assert.False(status.UpdateWatermark(1, 2));
        Assert.False(status.IsIdle);
        Assert.Equal(5, status.CombinedWatermark);

        Assert.False(status.UpdateStatus(1, true));
        Assert.True(status.IsIdle);
        Assert.False(status.UpdateStatus(0, false));
        Assert.False(status.IsIdle);
    }

    [Fact]
    public void TestInvalidIndex()
    {
        IndexedCombinedWatermarkStatus status = IndexedCombinedWatermarkStatus.ForInputsCount(2);

        Assert.Throws<ArgumentException>(() => status.UpdateWatermark(2, 1));
        Assert.Throws<ArgumentException>(() => status.UpdateStatus(2, true));
        Assert.Throws<IndexOutOfRangeException>(() => status.UpdateWatermark(-1, 1));
    }

    [Fact]
    public void TestNoInputs()
    {
        IndexedCombinedWatermarkStatus status = IndexedCombinedWatermarkStatus.ForInputsCount(0);

        Assert.Equal(long.MinValue, status.CombinedWatermark);
        Assert.False(status.IsIdle);
    }
}
