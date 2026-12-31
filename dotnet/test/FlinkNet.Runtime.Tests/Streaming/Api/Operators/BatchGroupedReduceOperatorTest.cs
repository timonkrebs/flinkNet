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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests <see cref="BatchGroupedReduceOperator{T, TKey}"/>.</summary>
public class BatchGroupedReduceOperatorTest
{
    [Fact]
    public void NoIncrementalResults()
    {
        using var testHarness = CreateTestHarness();

        testHarness.ProcessElement(new StreamRecord<string>("hello"));
        testHarness.ProcessElement(new StreamRecord<string>("hello"));
        testHarness.ProcessElement(new StreamRecord<string>("ciao"));
        testHarness.ProcessElement(new StreamRecord<string>("ciao"));

        Assert.Empty(testHarness.Output);
    }

    [Fact]
    public void ResultsOnMaxWatermark()
    {
        using var testHarness = CreateTestHarness();

        testHarness.ProcessElement(new StreamRecord<string>("hello"));
        testHarness.ProcessElement(new StreamRecord<string>("hello"));
        testHarness.ProcessElement(new StreamRecord<string>("ciao"));
        testHarness.ProcessElement(new StreamRecord<string>("ciao"));
        testHarness.ProcessElement(new StreamRecord<string>("ciao"));

        testHarness.ProcessWatermark(long.MaxValue);

        AssertResults(testHarness, "ciaociaociao", "hellohello");
    }

    [Fact]
    public void ResultForSingleInput()
    {
        using var testHarness = CreateTestHarness();

        testHarness.ProcessElement(new StreamRecord<string>("hello"));
        testHarness.ProcessElement(new StreamRecord<string>("ciao"));

        testHarness.ProcessWatermark(long.MaxValue);

        AssertResults(testHarness, "ciao", "hello");
    }

    /// <summary>The results may have any order, but the watermark has to come after them.</summary>
    private static void AssertResults(
        KeyedOneInputStreamOperatorTestHarness<string, string, string> testHarness, params string[] results)
    {
        Assert.Equal(results.Length + 1, testHarness.Output.Count);
        Assert.Equal(new Watermark(long.MaxValue), testHarness.Output.Last());
        Assert.Equal(
            results.Select(result => new StreamRecord<string>(result, long.MaxValue)),
            testHarness.GetRecordOutput().OrderBy(record => record.Value, StringComparer.Ordinal));
    }

    private static KeyedOneInputStreamOperatorTestHarness<string, string, string> CreateTestHarness()
    {
        var @operator =
            new BatchGroupedReduceOperator<string, string>(new Concatenator(), StringSerializer.Instance);
        var testHarness = new KeyedOneInputStreamOperatorTestHarness<string, string, string>(
            @operator, input => input, BasicTypeInfo.StringTypeInfo);
        testHarness.Setup();
        testHarness.Open();

        return testHarness;
    }

    private sealed class Concatenator : IReduceFunction<string>
    {
        public string Reduce(string value1, string value2) => value1 + value2;
    }
}
