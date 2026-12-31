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

using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Not in Java: tests for <see cref="TimestampedCollector{T}"/>.</summary>
public class TimestampedCollectorTest
{
    private readonly RecordingOutput<int> _output = new();

    private readonly TimestampedCollector<int> _collector;

    public TimestampedCollectorTest() => _collector = new TimestampedCollector<int>(_output);

    [Fact]
    public void TestTimestamps()
    {
        _collector.Collect(1);
        _collector.SetAbsoluteTimestamp(10);
        _collector.Collect(2);
        _collector.SetTimestamp(new StreamRecord<string>("a", 20));
        _collector.Collect(3);
        _collector.Collect(4);
        _collector.SetTimestamp(new StreamRecord<string>("a"));
        _collector.Collect(5);
        _collector.SetAbsoluteTimestamp(30);
        _collector.EraseTimestamp();
        _collector.Collect(6);

        Assert.Equal(
            [
                new StreamRecord<int>(1),
                new StreamRecord<int>(2, 10),
                new StreamRecord<int>(3, 20),
                new StreamRecord<int>(4, 20),
                new StreamRecord<int>(5),
                new StreamRecord<int>(6),
            ],
            _output.Elements);
    }

    [Fact]
    public void TestForwardsEverythingElse()
    {
        _collector.EmitWatermark(new Watermark(5));
        Assert.Equal([new Watermark(5)], _output.Elements);

        _output.AssertForwardsOtherElements(_collector, _collector.Close);
    }
}
