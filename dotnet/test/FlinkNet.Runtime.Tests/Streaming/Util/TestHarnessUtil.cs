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

using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using Xunit;

namespace FlinkNet.Tests.Streaming.Util;

/// <summary>Utils for working with the various test harnesses.</summary>
public static class TestHarnessUtil
{
    /// <summary>Extracts the raw elements from the given output list.</summary>
    public static IReadOnlyList<TOut> GetRawElementsFromOutput<TOut>(IEnumerable<object> output) =>
        [.. output.OfType<StreamRecord<TOut>>().Select(record => record.Value)];

    /// <summary>Compare the two lists containing operator/task output by converting them to arrays
    /// first.</summary>
    public static void AssertOutputEquals(IEnumerable<object> expected, IEnumerable<object> actual) =>
        Assert.Equal(expected.ToArray(), actual.ToArray());

    /// <summary>Compare the two queues containing operator/task output by converting them to an array first.
    /// The records between two watermarks can have any order.</summary>
    public static void AssertOutputEqualsSorted<TSortKey>(
        IEnumerable<object> expected, IEnumerable<object> actual, Func<object, TSortKey> sortKey)
    {
        object[] expectedElements = [.. expected];
        object[] actualElements = [.. actual];
        Assert.Equal(expectedElements.Length, actualElements.Length);

        // first, compare only watermarks, their position should be deterministic
        Assert.All(
            expectedElements.Zip(actualElements).Where(pair => pair.First is Watermark),
            pair => Assert.Equal(pair.First, pair.Second));

        Assert.Equal(
            expectedElements.OfType<StreamRecord>().OrderBy(sortKey).ToArray(),
            actualElements.OfType<StreamRecord>().OrderBy(sortKey).ToArray());
    }

    /// <summary>Verify no StreamRecord is equal to or later than any watermarks. This is checked over the
    /// order of the elements</summary>
    /// <param name="elements">An iterable containing StreamRecords and watermarks</param>
    /// <typeparam name="T">The type of the records.</typeparam>
    public static void AssertNoLateRecords<T>(IEnumerable<object> elements)
    {
        // check that no watermark is violated
        long highestWatermark = long.MinValue;

        foreach (object elem in elements)
        {
            if (elem is Watermark watermark)
            {
                highestWatermark = watermark.Timestamp;
            }
            else if (elem is StreamRecord<T> record)
            {
                Assert.True(highestWatermark < record.Timestamp, "Late data was emitted after join");
            }
        }
    }

    /// <summary>Get the operator's state after processing given inputs.</summary>
    /// <param name="testHarness">A operator whose state is computed</param>
    /// <param name="input">A list of inputs</param>
    /// <returns>The operator's snapshot</returns>
    public static OperatorSubtaskState BuildSubtaskState<TIn, TOut>(
        OneInputStreamOperatorTestHarness<TIn, TOut> testHarness, IEnumerable<TIn> input)
    {
        testHarness.InitializeEmptyState();
        testHarness.Open();

        testHarness.ProcessElements(input.Select(value => new StreamRecord<TIn>(value)));

        testHarness.PrepareSnapshotPreBarrier(1);
        OperatorSubtaskState operatorSubtaskState = testHarness.Snapshot(1, 1);
        testHarness.Close();

        return operatorSubtaskState;
    }
}
