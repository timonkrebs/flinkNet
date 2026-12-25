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

using FlinkNet.Api.Connector.DsV2;
using FlinkNet.Api.Connector.Sink2;
using FlinkNet.Api.Connector.Source.Lib;
using Xunit;

namespace FlinkNet.Tests.Api.Connector.DsV2;

using NumberSequenceSplit = NumberSequenceSource.NumberSequenceSplit;

/// <summary>Tests for <see cref="DataStreamV2SourceUtils"/> and <see cref="DataStreamV2SinkUtils"/>. Java has
/// no test class for them.</summary>
public class DataStreamV2UtilsTest
{
    [Fact]
    public void TestWrapSource()
    {
        var source = new NumberSequenceSource(1, 2);

        ISource<long> wrapped = DataStreamV2SourceUtils.WrapSource(source);

        Assert.Same(
            source,
            Assert.IsType<WrappedSource<long, NumberSequenceSplit, ICollection<NumberSequenceSplit>>>(wrapped)
                .Source);
    }

    [Fact]
    public void TestFromData()
    {
        string[] data = ["a", "b"];

        ISource<string> source = DataStreamV2SourceUtils.FromData(data);

        Assert.Same(data, Assert.IsType<FromDataSource<string>>(source).Data);
        Assert.Throws<ArgumentNullException>(() => DataStreamV2SourceUtils.FromData<string>(null!));
    }

    [Fact]
    public void TestWrapSink()
    {
        var sink = new TestingSink();

        FlinkNet.Api.Connector.DsV2.ISink<string> wrapped = DataStreamV2SinkUtils.WrapSink(sink);

        Assert.Same(sink, Assert.IsType<WrappedSink<string>>(wrapped).Sink);
    }

    private sealed class TestingSink : FlinkNet.Api.Connector.Sink2.ISink<string>
    {
        public ISinkWriter<string> CreateWriter(IWriterInitContext context) =>
            throw new NotSupportedException();
    }
}
