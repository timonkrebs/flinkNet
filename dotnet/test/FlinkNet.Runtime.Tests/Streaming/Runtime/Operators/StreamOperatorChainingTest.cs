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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Runtime.Io.Network.Api.Writer;
using FlinkNet.Runtime.Plugable;
using FlinkNet.Streaming.Api.Functions;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Operators;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for stream operator chaining behaviour.</summary>
public class StreamOperatorChainingTest
{
    private readonly SharedReference<List<string>> _sink1Results = new([]);

    private readonly SharedReference<List<string>> _sink2Results = new([]);

    private readonly SharedReference<List<string>> _sink3Results = new([]);

    [Fact]
    public void TestMultiChainingWithObjectReuse() => TestMultiChaining(objectReuse: true);

    [Fact]
    public void TestMultiChainingWithoutObjectReuse() => TestMultiChaining(objectReuse: false);

    /// <summary>Verify that multi-chaining works.</summary>
    private void TestMultiChaining(bool objectReuse)
    {
        var chain = new TestChain();
        TestChain.Operator<int> main = chain.Main(
            new StreamMap<int, int>(new Map<int, int>(value => value)), IntSerializer.Instance);
        AddSink(main, "First", _sink1Results);
        AddSink(main, "Second", _sink2Results);

        Process(chain, objectReuse, 1, 2, 3);

        Assert.Equal(["First: 1", "First: 2", "First: 3"], _sink1Results.Value);
        Assert.Equal(["Second: 1", "Second: 2", "Second: 3"], _sink2Results.Value);
    }

    [Fact]
    public void TestMultiChainingWithSplitWithObjectReuse() => TestMultiChainingWithSplit(objectReuse: true);

    [Fact]
    public void TestMultiChainingWithSplitWithoutObjectReuse() =>
        TestMultiChainingWithSplit(objectReuse: false);

    /// <summary>Verify that multi-chaining works with side outputs.</summary>
    private void TestMultiChainingWithSplit(bool objectReuse)
    {
        var oneOutput = new OutputTag<int>("one");
        var otherOutput = new OutputTag<int>("other");
        var chain = new TestChain();
        TestChain.Operator<string> split = chain
            .Main(new StreamMap<int, int>(new Map<int, int>(value => value)), IntSerializer.Instance)
            .Chain(
                new ProcessOperator<int, string>(new Split(oneOutput, otherOutput)),
                StringSerializer.Instance);
        AddSink(split, oneOutput, "First 1", _sink1Results);
        AddSink(split, oneOutput, "First 2", _sink2Results);
        AddSink(split, otherOutput, "Second", _sink3Results);

        Process(chain, objectReuse, 1, 2, 3);

        Assert.Equal(["First 1: 1"], _sink1Results.Value);
        Assert.Equal(["First 2: 1"], _sink2Results.Value);
        Assert.Equal(["Second: 2", "Second: 3"], _sink3Results.Value);
    }

    /// <summary>Not in Java: operators that change a record must not affect others which get the same record,
    /// with and without object reuse. The value itself is only copied without object reuse.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestOperatorsThatChangeRecords(bool objectReuse)
    {
        var chain = new TestChain();
        TestChain.Operator<int[]> main = chain.Main(
            new StreamMap<int[], int[]>(new Map<int[], int[]>(value => value)),
            PrimitiveArraySerializer<int>.Instance);
        for (int i = 0; i < 2; i++)
        {
            main.Chain(new ReplacingOperator(_sink1Results), PrimitiveArraySerializer<int>.Instance);
        }

        int[] value = [1];
        Process<int[]>(chain, objectReuse, [value]);

        // the operators increment the first number, and the timestamp of the record
        Assert.Equal(objectReuse ? ["2 @ 1", "3 @ 1"] : ["2 @ 1", "2 @ 1"], _sink1Results.Value);
        Assert.Equal(objectReuse ? 3 : 1, value[0]);
    }

    private static void AddSink<T>(
        TestChain.Operator<T> @operator, string prefix, SharedReference<List<string>> results) =>
        @operator
            .Chain(CreateMap<T>(prefix), StringSerializer.Instance)
            .Chain(CreateSink(results), StringSerializer.Instance);

    private static void AddSink<T>(
        TestChain.Operator<string> @operator,
        OutputTag<T> outputTag,
        string prefix,
        SharedReference<List<string>> results) =>
        @operator
            .ChainSideOutput(outputTag, CreateMap<T>(prefix), StringSerializer.Instance)
            .Chain(CreateSink(results), StringSerializer.Instance);

    private static StreamMap<T, string> CreateMap<T>(string prefix) =>
        new(new Map<T, string>(value => $"{prefix}: {value}"));

    private static StreamMap<string, string> CreateSink(SharedReference<List<string>> results) =>
        new(
            new Map<string, string>(
                value =>
                {
                    results.Value.Add(value);
                    return value;
                }));

    private static void Process<T>(TestChain chain, bool objectReuse, params T[] values)
    {
        var configuration = new Configuration();
        chain.WriteTo(configuration);
        var executionConfig = new ExecutionConfig();
        if (objectReuse)
        {
            executionConfig.EnableObjectReuse();
        }

        var environment =
            new TestEnvironment { TaskConfiguration = configuration, ExecutionConfig = executionConfig };
        var operatorChain = new RegularOperatorChain<T, StreamMap<T, T>>(
            new MockStreamTask(environment, new TestProcessingTimeService()),
            new NonRecordWriter<SerializationDelegate<StreamElement>>());
        foreach (StreamOperatorWrapper wrapper in operatorChain.GetAllOperators(reverse: true))
        {
            wrapper.StreamOperator.Open();
        }

        foreach (T value in values)
        {
            operatorChain.MainOperator!.ProcessElement(new StreamRecord<T>(value, 0));
        }
    }

    private sealed class Map<TIn, TOut>(Func<TIn, TOut> map) : IMapFunction<TIn, TOut>
    {
        TOut IMapFunction<TIn, TOut>.Map(TIn value) => map(value);
    }

    private sealed class Split(OutputTag<int> oneOutput, OutputTag<int> otherOutput)
        : ProcessFunction<int, string>
    {
        public override void ProcessElement(int value, Context context, ICollector<string> output) =>
            context.Output(value == 1 ? oneOutput : otherOutput, value);
    }

    /// <summary>Changes the record that it gets, and its value.</summary>
    private sealed class ReplacingOperator(SharedReference<List<string>> results)
        : AbstractStreamOperator<int[]>, IOneInputStreamOperator<int[], int[]>
    {
        public void ProcessElement(StreamRecord<int[]> element)
        {
            element.Value[0]++;
            element.SetTimestamp(element.Timestamp + 1);
            results.Value.Add($"{element.Value[0]} @ {element.Timestamp}");
        }
    }
}
