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

using FlinkNet.Streaming.Api.Operators.Source;
using FlinkNet.Streaming.Api.Watermarks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Source;

/// <summary>Unit tests for the <see cref="WatermarkSampler"/>.</summary>
public class WatermarkSamplerTest
{
    private static readonly long Uninitialized = Watermark.Uninitialized.Timestamp;

    [Fact]
    public void TestCapacity0()
    {
        var ringBuffer = new WatermarkSampler(0);
        AssertSamples(ringBuffer, Uninitialized, Uninitialized);

        ringBuffer.AddLatest(13);
        AssertSamples(ringBuffer, 13, 13);

        ringBuffer.AddLatest(42);
        ringBuffer.Sample();
        AssertSamples(ringBuffer, 42, 42);
    }

    [Fact]
    public void TestCapacity2()
    {
        var ringBuffer = new WatermarkSampler(2);
        AssertSamples(ringBuffer, Uninitialized, Uninitialized);

        ringBuffer.AddLatest(13);
        ringBuffer.AddLatest(42);
        ringBuffer.Sample();
        AssertSamples(ringBuffer, Uninitialized, 42);

        ringBuffer.AddLatest(44);
        ringBuffer.Sample();
        AssertSamples(ringBuffer, 42, 44);

        ringBuffer.AddLatest(1337);
        ringBuffer.Sample();
        AssertSamples(ringBuffer, 44, 1337);
    }

    [Fact]
    public void TestCapacity3()
    {
        var ringBuffer = new WatermarkSampler(3);
        AssertSamples(ringBuffer, Uninitialized, Uninitialized);

        ringBuffer.AddLatest(42);
        ringBuffer.Sample();
        AssertSamples(ringBuffer, Uninitialized, 42);

        ringBuffer.AddLatest(44);
        ringBuffer.Sample();
        AssertSamples(ringBuffer, Uninitialized, 44);

        ringBuffer.AddLatest(1337);
        ringBuffer.Sample();
        AssertSamples(ringBuffer, 42, 1337);

        ringBuffer.AddLatest(0);
        ringBuffer.Sample();
        AssertSamples(ringBuffer, 44, 0);
    }

    private static void AssertSamples(WatermarkSampler ringBuffer, long oldestSample, long latest)
    {
        Assert.Equal(oldestSample, ringBuffer.OldestSample);
        Assert.Equal(latest, ringBuffer.Latest);
    }
}
