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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.EventTime;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Connector.Source;
using FlinkNet.Api.Connector.Source.Lib;
using FlinkNet.Core.Io;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Tests.Api.Connector.Source.Mocks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Not in Java: tests for the <see cref="SourceOperatorFactory{TOut,TSplit,TEnumChk}"/>.</summary>
public class SourceOperatorFactoryTest
{
    [Fact]
    public void TestProperties()
    {
        IStreamOperatorFactory<int> factory = SourceOperatorFactory.Create(
            new MockSource(Boundedness.ContinuousUnbounded), WatermarkStrategy.NoWatermarks<int>());

        Assert.True(factory.IsStreamSource);
        Assert.Equal(typeof(SourceOperator<int, MockSourceSplit>), factory.StreamOperatorClass);
        Assert.Equal(
            Boundedness.ContinuousUnbounded,
            ((SourceOperatorFactory<int, MockSourceSplit, HashSet<MockSourceSplit>>)factory).Boundedness);
        Assert.Equal(
            Boundedness.Bounded,
            SourceOperatorFactory.Create(
                new NumberSequenceSource(1, 2), WatermarkStrategy.NoWatermarks<long>()).Boundedness);
    }

    /// <summary>Only some sources want to know the type of their records.</summary>
    [Fact]
    public void TestOutputType()
    {
        var source = new ConfigurableSource();
        IStreamOperatorFactory<int> factory =
            SourceOperatorFactory.Create(source, WatermarkStrategy.NoWatermarks<int>());
        IStreamOperatorFactory<int> other = SourceOperatorFactory.Create(
            new MockSource(Boundedness.Bounded), WatermarkStrategy.NoWatermarks<int>());
        Assert.True(factory.IsOutputTypeConfigurable);
        Assert.False(other.IsOutputTypeConfigurable);

        var executionConfig = new ExecutionConfig();
        factory.SetOutputType(BasicTypeInfo.IntTypeInfo, executionConfig);
        other.SetOutputType(BasicTypeInfo.IntTypeInfo, executionConfig);
        Assert.Equal((BasicTypeInfo.IntTypeInfo, executionConfig), source.OutputType);
    }

    [Fact]
    public void TestNull()
    {
        var source = new MockSource(Boundedness.Bounded);
        IWatermarkStrategy<int> strategy = WatermarkStrategy.NoWatermarks<int>();

        Assert.Throws<ArgumentNullException>("source", () => SourceOperatorFactory.Create<
            int, MockSourceSplit, HashSet<MockSourceSplit>>(null!, strategy));
        Assert.Throws<ArgumentNullException>(
            "watermarkStrategy", () => SourceOperatorFactory.Create(source, null!));
    }

    private sealed class ConfigurableSource
        : ISource<int, MockSourceSplit, HashSet<MockSourceSplit>>, IOutputTypeConfigurable<int>
    {
        public (TypeInformation<int>, ExecutionConfig)? OutputType { get; private set; }

        public void SetOutputType(TypeInformation<int> outTypeInfo, ExecutionConfig executionConfig) =>
            OutputType = (outTypeInfo, executionConfig);

        public Boundedness Boundedness => Boundedness.Bounded;

        public ISourceReader<int, MockSourceSplit> CreateReader(ISourceReaderContext readerContext) =>
            throw new NotSupportedException();

        public ISplitEnumerator<MockSourceSplit, HashSet<MockSourceSplit>> CreateEnumerator(
            ISplitEnumeratorContext<MockSourceSplit> enumContext) => throw new NotSupportedException();

        public ISplitEnumerator<MockSourceSplit, HashSet<MockSourceSplit>> RestoreEnumerator(
            ISplitEnumeratorContext<MockSourceSplit> enumContext, HashSet<MockSourceSplit> checkpoint) =>
            throw new NotSupportedException();

        public ISimpleVersionedSerializer<MockSourceSplit> GetSplitSerializer() =>
            throw new NotSupportedException();

        public ISimpleVersionedSerializer<HashSet<MockSourceSplit>> GetEnumeratorCheckpointSerializer() =>
            throw new NotSupportedException();
    }
}
