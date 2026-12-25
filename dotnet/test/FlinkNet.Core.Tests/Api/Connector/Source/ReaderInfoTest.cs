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
using Xunit;

namespace FlinkNet.Tests.Api.Connector.Source;

/// <summary>Tests for the <see cref="ReaderInfo"/>. Java has no test class for it.</summary>
public class ReaderInfoTest
{
    [Fact]
    public void TestReportedSplits()
    {
        TestingSplit split = new("a");

        ReaderInfo info = ReaderInfo.CreateReaderInfo(3, "host", [split]);

        Assert.Equal(3, info.SubtaskId);
        Assert.Equal("host", info.Location);
        Assert.Same(split, Assert.Single(info.GetReportedSplitsOnRegistration<TestingSplit>()));
        Assert.Empty(new ReaderInfo(3, "host").GetReportedSplitsOnRegistration<TestingSplit>());
    }

    [Fact]
    public void TestEquals()
    {
        ReaderInfo info = ReaderInfo.CreateReaderInfo<TestingSplit>(3, "host", [new("a"), new("b")]);

        ReaderInfo same = ReaderInfo.CreateReaderInfo<TestingSplit>(3, "host", [new("a"), new("b")]);
        Assert.Equal(info, same);
        Assert.Equal(info.GetHashCode(), same.GetHashCode());
        Assert.NotEqual(info, ReaderInfo.CreateReaderInfo<TestingSplit>(2, "host", [new("a"), new("b")]));
        Assert.NotEqual(info, ReaderInfo.CreateReaderInfo<TestingSplit>(3, "host2", [new("a"), new("b")]));
        Assert.NotEqual(info, ReaderInfo.CreateReaderInfo<TestingSplit>(3, "host", [new("b"), new("a")]));
        Assert.NotEqual(info, new ReaderInfo(3, "host"));
        Assert.False(info.Equals(null));
    }
}
