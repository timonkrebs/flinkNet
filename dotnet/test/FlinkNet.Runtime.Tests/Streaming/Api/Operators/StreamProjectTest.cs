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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Tuples;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>
/// Tests for <see cref="StreamProject{TIn, TOut}"/>. These test that:
///
/// <list type="bullet">
/// <item>Timestamps of processed elements match the input timestamp</item>
/// <item>Watermarks are correctly forwarded</item>
/// </list>
/// </summary>
public class StreamProjectTest
{
    [Fact]
    public void TestProject()
    {
        var @operator = new StreamProject<Tuple5<int, string, int, string, int>, Tuple3<int, int, string>>(
            [4, 4, 3],
            TypeInformation.Of<Tuple3<int, int, string>>().CreateSerializer(new SerializerConfigImpl()));

        using var testHarness = new OneInputStreamOperatorTestHarness<
            Tuple5<int, string, int, string, int>, Tuple3<int, int, string>>(@operator);

        const long initialTime = 0L;

        testHarness.Open();

        testHarness.ProcessElement(
            new Tuple5<int, string, int, string, int>(2, "a", 3, "b", 4), initialTime + 1);
        testHarness.ProcessElement(
            new Tuple5<int, string, int, string, int>(2, "s", 3, "c", 2), initialTime + 2);
        testHarness.ProcessElement(
            new Tuple5<int, string, int, string, int>(2, "a", 3, "c", 2), initialTime + 3);
        testHarness.ProcessWatermark(new Watermark(initialTime + 2));
        testHarness.ProcessElement(
            new Tuple5<int, string, int, string, int>(2, "a", 3, "a", 7), initialTime + 4);

        TestHarnessUtil.AssertOutputEquals(
            [
                new StreamRecord<Tuple3<int, int, string>>(new(4, 4, "b"), initialTime + 1),
                new StreamRecord<Tuple3<int, int, string>>(new(2, 2, "c"), initialTime + 2),
                new StreamRecord<Tuple3<int, int, string>>(new(2, 2, "c"), initialTime + 3),
                new Watermark(initialTime + 2),
                new StreamRecord<Tuple3<int, int, string>>(new(7, 7, "a"), initialTime + 4),
            ],
            testHarness.Output);
    }
}
