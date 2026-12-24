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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Functions.Util;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Tuples;
using FlinkNet.Configuration;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Functions;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>Tests for <see cref="AbstractRichFunction"/> and the rich functions.</summary>
public class RichFunctionTest
{
    [Fact]
    public void TestRuntimeContext()
    {
        var function = new SplitWords();
        var context = new TestRuntimeContext();

        var e = Assert.Throws<InvalidOperationException>(() => function.RuntimeContext);
        Assert.Equal("The runtime context has not been initialized.", e.Message);

        ((IRichFunction)function).RuntimeContext = context;
        Assert.Same(context, function.RuntimeContext);

        function.RuntimeContext = null!;
        Assert.Throws<InvalidOperationException>(() => function.RuntimeContext);
    }

    [Fact]
    public void TestInterruptibleTimers()
    {
        var config = new Configuration();

        Assert.False(((IRichFunction)new MinimalFunction()).UseInterruptibleTimers(config));
        Assert.False(((IRichFunction)new CountPerKey()).UseInterruptibleTimers(config));
        Assert.True(((IRichFunction)new SplitWords()).UseInterruptibleTimers(config));
    }

    /// <summary>The life cycle of a function: the system sets the context and opens the function, then
    /// calls it as a plain function for each element, and closes it in the end.</summary>
    [Fact]
    public void TestLifeCycle()
    {
        var function = new SplitWords();
        IFlatMapFunction<string, string> flatMap = function;
        var words = new List<string>();
        var output = new ListCollector<string>(words);
        var context = new TestRuntimeContext();

        FunctionUtils.SetFunctionRuntimeContext(flatMap, context);
        var configuration = new Configuration();
        configuration.SetString("separator", ",");
        FunctionUtils.OpenFunction(flatMap, new WithConfigurationOpenContext(configuration));
        flatMap.FlatMap("a,b", output);
        flatMap.FlatMap("", output);
        flatMap.FlatMap("c", output);
        Assert.False(function.IsClosed);
        FunctionUtils.CloseFunction(flatMap);

        Assert.True(function.IsClosed);
        Assert.Equal(["a", "b", "c"], words);
        Assert.Equal(3, context.GetIntCounter("words").LocalValue);
    }

    /// <summary>The example in the documentation of <see cref="IRuntimeContext"/>.</summary>
    [Fact]
    public void TestStatePerKey()
    {
        var context = new KeyedRuntimeContext();
        var function = new CountPerKey { RuntimeContext = context };
        function.Open(DefaultOpenContext.Instance);

        var results = new List<Tuple2<string, long>>();
        foreach (string word in new[] { "a", "b", "a", "a", "b" })
        {
            context.CurrentKey = word;
            results.Add(function.Map(word));
        }

        Assert.Equal(
            [
                Tuple2.Of("a", 1L), Tuple2.Of("b", 1L), Tuple2.Of("a", 2L), Tuple2.Of("a", 3L),
                Tuple2.Of("b", 2L),
            ],
            results);
    }

    /// <summary>Does not extend <see cref="AbstractRichFunction"/>.</summary>
    private sealed class MinimalFunction : IRichFunction
    {
        public IRuntimeContext RuntimeContext { get; set; } = null!;

        public void Open(IOpenContext openContext)
        {
        }

        public void Close()
        {
        }
    }

    private sealed class SplitWords : RichFlatMapFunction<string, string>
    {
        private string _separator = " ";

        public bool IsClosed { get; private set; }

        public override void Open(IOpenContext openContext)
        {
            if (openContext is WithConfigurationOpenContext context)
            {
                _separator = context.Configuration.GetString("separator", _separator);
            }
        }

        public override void FlatMap(string value, ICollector<string> output)
        {
            foreach (string word in value.Split(_separator, StringSplitOptions.RemoveEmptyEntries))
            {
                RuntimeContext.GetIntCounter("words").Add(1);
                output.Collect(word);
            }
        }

        public override void Close() => IsClosed = true;

        public override bool UseInterruptibleTimers(IReadableConfig config) => true;
    }

    private sealed class CountPerKey : RichMapFunction<string, Tuple2<string, long>>
    {
        private IValueState<long?> _state = null!;

        public override void Open(IOpenContext openContext) =>
            _state = RuntimeContext.GetState(new ValueStateDescriptor<long?>("count"));

        public override Tuple2<string, long> Map(string value)
        {
            long count = (_state.Value() ?? 0) + 1;
            _state.Update(count);
            return Tuple2.Of(value, count);
        }
    }

    /// <summary>Has a value state in memory, like the function of a KeyedStream.</summary>
    private sealed class KeyedRuntimeContext : TestRuntimeContext
    {
        public string CurrentKey { get; set; } = "";

        public override IValueState<T> GetState<T>(ValueStateDescriptor<T> stateProperties) =>
            new MemoryValueState<T>(this);

        private sealed class MemoryValueState<T>(KeyedRuntimeContext context) : IValueState<T>
        {
            private readonly Dictionary<string, T?> _values = [];

            public T? Value() => _values.GetValueOrDefault(context.CurrentKey);

            public void Update(T? value) => _values[context.CurrentKey] = value;

            public void Clear() => _values.Remove(context.CurrentKey);
        }
    }
}
