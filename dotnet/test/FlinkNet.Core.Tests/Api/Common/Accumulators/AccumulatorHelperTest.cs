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

using System.Reflection;
using System.Reflection.Emit;
using FlinkNet.Api.Common.Accumulators;
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Util;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Accumulators;

public class AccumulatorHelperTest
{
    [Fact]
    public void TestMergeInto()
    {
        var target = new Dictionary<string, OptionalFailure<IAccumulator>>();
        var counter = new IntCounter(1);
        var histogram = new Histogram();
        histogram.Add(3);
        var toMerge = new Dictionary<string, IAccumulator> { ["counter"] = counter };

        AccumulatorHelper.MergeInto(target, toMerge);
        Assert.NotSame(counter, target["counter"].Get());

        toMerge["histogram"] = histogram;
        AccumulatorHelper.MergeInto(target, toMerge);
        AccumulatorHelper.MergeInto(target, toMerge);

        Assert.Equal("IntCounter 3", target["counter"].Get().ToString());
        Assert.Equal("{3=2}", target["histogram"].Get().ToString());
        Assert.Equal(1, counter.LocalValue);
        Assert.Equal("{3=1}", histogram.ToString());
    }

    [Fact]
    public void TestGetResultsFormatted()
    {
        var results = new Dictionary<string, object?>
        {
            ["number"] = 1.5,
            ["text"] = "a b",
            ["list"] = new List<int> { 1, 2, 3 },
            ["set"] = new HashSet<string> { "a" },
            ["array"] = new byte[4],
            ["histogram"] = new SortedDictionary<int, int> { [1] = 2, [3] = 4 },
            ["nothing"] = null,
        };

        string[] expected =
        [
            "- number (System.Double): 1.5",
            "- text (System.String): a b",
            "- list (System.Collections.Generic.List`1[System.Int32]) [3 elements]",
            "- set (System.Collections.Generic.HashSet`1[System.String]) [1 elements]",
            "- array (System.Byte[]) [4 elements]",
            "- histogram (System.Collections.Generic.SortedDictionary`2[System.Int32,System.Int32]): "
                + "{1=2, 3=4}",
            "- nothing: null",
            "",
        ];
        Assert.Equal(expected, AccumulatorHelper.GetResultsFormatted(results).Split(Environment.NewLine));
        Assert.Empty(AccumulatorHelper.GetResultsFormatted(new Dictionary<string, object?>()));
    }

    /// <summary>An accumulator can keep a part of the one that it merges, which can still change.</summary>
    [Fact]
    public void TestMergeIntoDoesNotShare()
    {
        var target = new Dictionary<string, OptionalFailure<IAccumulator>>();
        var accumulator = new KeepingAccumulator();
        var toMerge = new Dictionary<string, IAccumulator> { ["n"] = accumulator };
        accumulator.Add(1);

        AccumulatorHelper.MergeInto(target, toMerge);
        AccumulatorHelper.MergeInto(target, toMerge);
        accumulator.Add(2);

        Assert.Equal([1], Assert.IsType<KeepingAccumulator>(target["n"].Get()).LocalValue);
    }

    /// <summary>An accumulator that fails does not affect the others.</summary>
    [Fact]
    public void TestMergeIntoWithFailures()
    {
        var target = new Dictionary<string, OptionalFailure<IAccumulator>>();
        var toMerge = new Dictionary<string, IAccumulator>
        {
            ["clone"] = new FailingAccumulator("Clone"),
            ["merge"] = new FailingAccumulator("Merge"),
            ["counter"] = new IntCounter(1),
        };

        AccumulatorHelper.MergeInto(target, toMerge);
        AssertFailure("clone", target["clone"]);
        Assert.False(target["merge"].IsFailure);

        AccumulatorHelper.MergeInto(target, toMerge);
        AccumulatorHelper.MergeInto(target, toMerge);
        AssertFailure("clone", target["clone"]);
        AssertFailure("merge", target["merge"]);
        Assert.Equal("IntCounter 3", target["counter"].Get().ToString());
    }

    [Fact]
    public void TestMergeIntoWithDifferentTypes()
    {
        var target = new Dictionary<string, OptionalFailure<IAccumulator>>
        {
            ["n"] = OptionalFailure<IAccumulator>.Of(new IntCounter()),
        };

        var e = Assert.Throws<NotSupportedException>(() => AccumulatorHelper.MergeInto(
            target, new Dictionary<string, IAccumulator> { ["n"] = new LongCounter() }));

        Assert.Equal(
            "The accumulator object 'n' was created with two different types: "
                + "FlinkNet.Api.Common.Accumulators.IntCounter and "
                + "FlinkNet.Api.Common.Accumulators.LongCounter",
            e.Message);
    }

    /// <summary>Java names the class loaders of such types.</summary>
    [Fact]
    public void TestCompareAccumulatorTypesWithSameName()
    {
        Type[] types = new[] { "First", "Second" }.Select(
            name => AssemblyBuilder.DefineDynamicAssembly(new AssemblyName(name), AssemblyBuilderAccess.Run)
                .DefineDynamicModule(name).DefineType("MyCounter").CreateType()).ToArray();

        var e = Assert.Throws<NotSupportedException>(
            () => AccumulatorHelper.CompareAccumulatorTypes("n", types[0], types[1]));

        Assert.Contains("MyCounter, First,", e.Message);
        Assert.Contains("MyCounter, Second,", e.Message);
        AccumulatorHelper.CompareAccumulatorTypes("n", types[0], types[0]);
    }

    [Fact]
    public void TestToResultMap()
    {
        IDictionary<string, OptionalFailure<object?>> results = AccumulatorHelper.ToResultMap(
            new Dictionary<string, IAccumulator>
            {
                ["counter"] = new IntCounter(3),
                ["null"] = new FailingAccumulator("nowhere"),
                ["value"] = new FailingAccumulator("LocalValue"),
            });

        Assert.Equal(3, results["counter"].Get());
        Assert.False(results["null"].IsFailure);
        Assert.Null(results["null"].Get());
        AssertFailure("value", results["value"]);
    }

    [Fact]
    public void TestCopy()
    {
        var counter = new IntCounter(1);

        IDictionary<string, IAccumulator> copy =
            AccumulatorHelper.Copy(new Dictionary<string, IAccumulator> { ["n"] = counter });
        counter.Add(1);

        Assert.Equal("IntCounter 1", Assert.IsType<IntCounter>(copy["n"]).ToString());
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestLogMessageOfFailure()
    {
        using var logged = new LoggerAuditing(typeof(AccumulatorHelper), LogLevel.Trace);

        IDictionary<string, OptionalFailure<object?>> results = AccumulatorHelper.ToResultMap(
            new Dictionary<string, IAccumulator>
            {
                ["logged"] = new FailingAccumulator("LocalValue"), ["n"] = new IntCounter(1),
            });

        AssertFailure("logged", results["logged"]);
        Exception cause = results["logged"].GetFailureCause()!.InnerException!;
        LogEvent logEvent = Assert.Single(logged.Events, logEvent => logEvent.Exception == cause);
        Assert.Equal(
            (LogLevel.Error, "Unexpected error while handling accumulator [logged]"),
            (logEvent.Level, logEvent.Message));
    }

    private static void AssertFailure<T>(string name, OptionalFailure<T> result)
    {
        Assert.True(result.IsFailure);
        var cause = Assert.IsType<FlinkException>(result.GetFailureCause());
        Assert.Equal("Unexpected error while handling accumulator [" + name + "]", cause.Message);
        Assert.IsType<InvalidOperationException>(cause.InnerException);
    }

    /// <summary>Takes over the list of an accumulator that it merges.</summary>
    private sealed class KeepingAccumulator : IAccumulator<int, List<int>>
    {
        public List<int> LocalValue { get; private set; } = [];

        public void Add(int value) => LocalValue.Add(value);

        public void ResetLocal() => LocalValue = [];

        public void Merge(IAccumulator<int, List<int>> other) => LocalValue = other.LocalValue;

        public IAccumulator<int, List<int>> Clone() =>
            new KeepingAccumulator { LocalValue = [.. LocalValue] };
    }

    private sealed class FailingAccumulator(string failingMember) : IAccumulator<string, string?>
    {
        public string? LocalValue => FailIn<string>("LocalValue");

        public void Add(string value) => throw new NotSupportedException();

        public void ResetLocal() => throw new NotSupportedException();

        public void Merge(IAccumulator<string, string?> other) => FailIn<string>("Merge");

        public IAccumulator<string, string?> Clone() =>
            FailIn<FailingAccumulator>("Clone") ?? new FailingAccumulator(failingMember);

        private T? FailIn<T>(string member) =>
            member == failingMember ? throw new InvalidOperationException(member) : default;
    }
}
