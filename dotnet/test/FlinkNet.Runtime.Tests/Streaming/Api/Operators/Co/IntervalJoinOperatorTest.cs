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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Runtime.Checkpoint;
using FlinkNet.Streaming.Api.Functions.Co;
using FlinkNet.Streaming.Api.Operators.Co;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators.Co;

using JoinedPair = Tuple2<IntervalJoinOperatorTest.TestElem, IntervalJoinOperatorTest.TestElem>;

/// <summary>Tests for <see cref="IntervalJoinOperator{TKey, T1, T2, TOut}"/>. Those tests cover correctness
/// and cleaning of state</summary>
public class IntervalJoinOperatorTest
{
    /// <summary>Whether the elements of the left stream arrive before those of the right one.</summary>
    public static readonly TheoryData<bool> LhsFasterThanRhs = new() { true, false };

    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestImplementationMirrorsCorrectly(bool lhsFasterThanRhs)
    {
        const long lowerBound = 1;
        const long upperBound = 3;

        const bool lowerBoundInclusive = true;
        const bool upperBoundInclusive = false;

        SetupHarness(lowerBound, lowerBoundInclusive, upperBound, upperBoundInclusive)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .AndExpect(
                StreamRecordOf(1, 2),
                StreamRecordOf(1, 3),
                StreamRecordOf(2, 3),
                StreamRecordOf(2, 4),
                StreamRecordOf(3, 4))
            .NoLateRecords()
            .Close();

        SetupHarness(-1 * upperBound, upperBoundInclusive, -1 * lowerBound, lowerBoundInclusive)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .AndExpect(
                StreamRecordOf(2, 1),
                StreamRecordOf(3, 1),
                StreamRecordOf(3, 2),
                StreamRecordOf(4, 2),
                StreamRecordOf(4, 3))
            .NoLateRecords()
            .Close();
    }

    /// <summary>lhs - 2 &lt;= rhs &lt;= rhs + 2</summary>
    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestNegativeInclusiveAndNegativeInclusive(bool lhsFasterThanRhs) =>
        SetupHarness(-2, true, -1, true)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .AndExpect(
                StreamRecordOf(2, 1),
                StreamRecordOf(3, 1),
                StreamRecordOf(3, 2),
                StreamRecordOf(4, 2),
                StreamRecordOf(4, 3))
            .NoLateRecords()
            .Close();

    /// <summary>lhs - 1 &lt;= rhs &lt;= rhs + 1</summary>
    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestNegativeInclusiveAndPositiveInclusive(bool lhsFasterThanRhs) =>
        SetupHarness(-1, true, 1, true)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .AndExpect(
                StreamRecordOf(1, 1),
                StreamRecordOf(1, 2),
                StreamRecordOf(2, 1),
                StreamRecordOf(2, 2),
                StreamRecordOf(2, 3),
                StreamRecordOf(3, 2),
                StreamRecordOf(3, 3),
                StreamRecordOf(3, 4),
                StreamRecordOf(4, 3),
                StreamRecordOf(4, 4))
            .NoLateRecords()
            .Close();

    /// <summary>lhs + 1 &lt;= rhs &lt;= lhs + 2</summary>
    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestPositiveInclusiveAndPositiveInclusive(bool lhsFasterThanRhs) =>
        SetupHarness(1, true, 2, true)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .AndExpect(
                StreamRecordOf(1, 2),
                StreamRecordOf(1, 3),
                StreamRecordOf(2, 3),
                StreamRecordOf(2, 4),
                StreamRecordOf(3, 4))
            .NoLateRecords()
            .Close();

    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestNegativeExclusiveAndNegativeExlusive(bool lhsFasterThanRhs) =>
        SetupHarness(-3, false, -1, false)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .AndExpect(StreamRecordOf(3, 1), StreamRecordOf(4, 2))
            .NoLateRecords()
            .Close();

    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestNegativeExclusiveAndPositiveExlusive(bool lhsFasterThanRhs) =>
        SetupHarness(-1, false, 1, false)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .AndExpect(
                StreamRecordOf(1, 1),
                StreamRecordOf(2, 2),
                StreamRecordOf(3, 3),
                StreamRecordOf(4, 4))
            .NoLateRecords()
            .Close();

    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestPositiveExclusiveAndPositiveExlusive(bool lhsFasterThanRhs) =>
        SetupHarness(1, false, 3, false)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .AndExpect(StreamRecordOf(1, 3), StreamRecordOf(2, 4))
            .NoLateRecords()
            .Close();

    [Fact]
    public void TestStateCleanupNegativeInclusiveNegativeInclusive() =>
        SetupHarness(-1, true, 0, true)
            .FillBothBuffers(1, 5)

            // set common watermark to 1 and check that data is cleaned
            .ProcessBothWatermarks(1)
            .AssertLeftBufferContainsOnly(2, 3, 4, 5)
            .AssertRightBufferContainsOnly(1, 2, 3, 4, 5)

            // set common watermark to 4 and check that data is cleaned
            .ProcessBothWatermarks(4)
            .AssertLeftBufferContainsOnly(5)
            .AssertRightBufferContainsOnly(4, 5)

            // set common watermark to 6 and check that data all buffers are empty
            .ProcessBothWatermarks(6)
            .AssertLeftBufferContainsOnly()
            .AssertRightBufferContainsOnly()
            .Close();

    [Fact]
    public void TestStateCleanupNegativePositiveNegativeExlusive() =>
        SetupHarness(-2, false, 1, false)
            .FillBothBuffers(1, 5)
            .ProcessBothWatermarks(1)
            .AssertLeftBufferContainsOnly(2, 3, 4, 5)
            .AssertRightBufferContainsOnly(1, 2, 3, 4, 5)
            .ProcessBothWatermarks(4)
            .AssertLeftBufferContainsOnly(5)
            .AssertRightBufferContainsOnly(4, 5)
            .ProcessBothWatermarks(6)
            .AssertLeftBufferContainsOnly()
            .AssertRightBufferContainsOnly()
            .Close();

    [Fact]
    public void TestStateCleanupPositiveInclusivePositiveInclusive() =>
        SetupHarness(0, true, 1, true)
            .FillBothBuffers(1, 5)
            .ProcessBothWatermarks(1)
            .AssertLeftBufferContainsOnly(1, 2, 3, 4, 5)
            .AssertRightBufferContainsOnly(2, 3, 4, 5)
            .ProcessBothWatermarks(4)
            .AssertLeftBufferContainsOnly(4, 5)
            .AssertRightBufferContainsOnly(5)
            .ProcessBothWatermarks(6)
            .AssertLeftBufferContainsOnly()
            .AssertRightBufferContainsOnly()
            .Close();

    [Fact]
    public void TestStateCleanupPositiveExlusivePositiveExclusive() =>
        SetupHarness(-1, false, 2, false)
            .FillBothBuffers(1, 5)
            .ProcessBothWatermarks(1)
            .AssertLeftBufferContainsOnly(1, 2, 3, 4, 5)
            .AssertRightBufferContainsOnly(2, 3, 4, 5)
            .ProcessBothWatermarks(4)
            .AssertLeftBufferContainsOnly(4, 5)
            .AssertRightBufferContainsOnly(5)
            .ProcessBothWatermarks(6)
            .AssertLeftBufferContainsOnly()
            .AssertRightBufferContainsOnly()
            .Close();

    [Fact]
    public void TestRestoreFromSnapshot()
    {
        // create first test harness
        OperatorSubtaskState handles;

        using (var testHarness = NewTestHarness(-1, true, 1, true))
        {
            testHarness.Setup();
            testHarness.Open();

            // process elements with first test harness
            for (int ts = 1; ts <= 3; ts++)
            {
                testHarness.ProcessElement1(CreateStreamRecord(ts, "lhs"));
                testHarness.ProcessWatermark1(new Watermark(ts));

                testHarness.ProcessElement2(CreateStreamRecord(ts, "rhs"));
                testHarness.ProcessWatermark2(new Watermark(ts));
            }

            // snapshot and validate output
            handles = testHarness.Snapshot(0, 0);
            testHarness.Close();

            TestHarnessUtil.AssertNoLateRecords<JoinedPair>(testHarness.Output);
            AssertOutput(
                [
                    StreamRecordOf(1, 1),
                    StreamRecordOf(1, 2),
                    StreamRecordOf(2, 1),
                    StreamRecordOf(2, 2),
                    StreamRecordOf(2, 3),
                    StreamRecordOf(3, 2),
                    StreamRecordOf(3, 3),
                ],
                testHarness.GetRecordOutput());
        }

        using (var newTestHarness = NewTestHarness(-1, true, 1, true))
        {
            // create new test harness from snapshpt
            newTestHarness.Setup();
            newTestHarness.InitializeState(handles);
            newTestHarness.Open();

            // process elements
            newTestHarness.ProcessElement1(CreateStreamRecord(4, "lhs"));
            newTestHarness.ProcessWatermark1(new Watermark(4));

            newTestHarness.ProcessElement2(CreateStreamRecord(4, "rhs"));
            newTestHarness.ProcessWatermark2(new Watermark(4));

            // assert expected output
            TestHarnessUtil.AssertNoLateRecords<JoinedPair>(newTestHarness.Output);
            AssertOutput(
                [StreamRecordOf(3, 4), StreamRecordOf(4, 3), StreamRecordOf(4, 4)],
                newTestHarness.GetRecordOutput());
        }
    }

    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestContextCorrectLeftTimestamp(bool lhsFasterThanRhs) =>
        TestContext(lhsFasterThanRhs, (left, _, ctx) => Assert.Equal(left.Ts, ctx.LeftTimestamp));

    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestReturnsCorrectTimestamp(bool lhsFasterThanRhs) =>
        TestContext(
            lhsFasterThanRhs, (left, right, ctx) => Assert.Equal(Math.Max(left.Ts, right.Ts), ctx.Timestamp));

    [Theory]
    [MemberData(nameof(LhsFasterThanRhs))]
    public void TestContextCorrectRightTimestamp(bool lhsFasterThanRhs) =>
        TestContext(lhsFasterThanRhs, (_, right, ctx) => Assert.Equal(right.Ts, ctx.RightTimestamp));

    private static void TestContext(
        bool lhsFasterThanRhs,
        Action<TestElem, TestElem, ProcessJoinFunction<TestElem, TestElem, JoinedPair>.Context> check)
    {
        var function = new CheckingFunction(check);
        SetupHarness(-1, true, 1, true, function: function)
            .ProcessElementsAndWatermarks(1, 4, lhsFasterThanRhs)
            .Close();
        Assert.Equal(10, function.NumPairs);
    }

    [Fact]
    public void TestFailsWithNoTimestampsLeft()
    {
        using var newTestHarness = NewTestHarness(0L, true, 0L, true);
        newTestHarness.Setup();
        newTestHarness.Open();

        // note that the StreamRecord has no timestamp in constructor
        Assert.Throws<FlinkException>(
            () => newTestHarness.ProcessElement1(new StreamRecord<TestElem>(new TestElem(0, "lhs"))));
    }

    [Fact]
    public void TestFailsWithNoTimestampsRight()
    {
        using var newTestHarness = NewTestHarness(0L, true, 0L, true);
        newTestHarness.Setup();
        newTestHarness.Open();

        // note that the StreamRecord has no timestamp in constructor
        Assert.Throws<FlinkException>(
            () => newTestHarness.ProcessElement2(new StreamRecord<TestElem>(new TestElem(0, "rhs"))));
    }

    [Fact]
    public void TestDiscardsLateData() =>
        SetupHarness(-1, true, 1, true)
            .FillBothBuffers(1, 3)
            .ProcessBothWatermarks(3)
            .ProcessElement1(1) // this element is late and should not be joined again
            .FillBothBuffers(4, 5)
            .AndExpect(
                StreamRecordOf(1, 1),
                StreamRecordOf(1, 2),
                StreamRecordOf(2, 1),
                StreamRecordOf(2, 2),
                StreamRecordOf(2, 3),
                StreamRecordOf(3, 2),
                StreamRecordOf(3, 3),
                StreamRecordOf(3, 4),
                StreamRecordOf(4, 3),
                StreamRecordOf(4, 4),
                StreamRecordOf(4, 5),
                StreamRecordOf(5, 4),
                StreamRecordOf(5, 5))
            .NoLateRecords()
            .Close();

    [Fact]
    public void TestLateData()
    {
        var leftLateTag = new OutputTag<TestElem>("left_late");
        var rightLateTag = new OutputTag<TestElem>("right_late");
        SetupHarness(-1, true, 1, true, leftLateTag, rightLateTag)
            .ProcessElement1(3)
            .ProcessElement2(3)
            .ProcessBothWatermarks(3)
            .ProcessElement1(4)
            .ProcessElement2(4)
            .ProcessElement1(1) // the left side element is late
            .ProcessElement2(2) // the right side element is late
            .ProcessElement1(5)
            .ProcessElement2(5)
            .AndExpect(
                StreamRecordOf(3, 3),
                StreamRecordOf(3, 4),
                StreamRecordOf(4, 3),
                StreamRecordOf(4, 4),
                StreamRecordOf(4, 5),
                StreamRecordOf(5, 4),
                StreamRecordOf(5, 5))
            .ExpectLateRecords(leftLateTag, CreateStreamRecord(1, "lhs"))
            .ExpectLateRecords(rightLateTag, CreateStreamRecord(2, "rhs"))
            .Close();
    }

    /// <summary>Not in Java: an element with the time of the watermark isn't late.</summary>
    [Fact]
    public void TestElementAtTheWatermark() =>
        SetupHarness(0, true, 0, true)
            .ProcessBothWatermarks(3)
            .ProcessElement1(3)
            .ProcessElement2(3)
            .AndExpect(StreamRecordOf(3, 3))
            .Close();

    /// <summary>Not in Java: results on a side output have the same timestamp as those on the main
    /// output.</summary>
    [Fact]
    public void TestSideOutputOfTheFunction()
    {
        using var testHarness =
            SetupHarness(-1, true, 1, true, function: new SideOutputFunction()).TestHarness;

        testHarness.ProcessElement1(new TestElem(1, "lhs"), 1);
        testHarness.ProcessElement2(new TestElem(2, "rhs"), 2);

        Assert.Equal(
            [new StreamRecord<string>("lhs:1 rhs:2", 2)],
            testHarness.GetSideOutput(SideOutputFunction.SideOutput));
        Assert.Empty(testHarness.GetRecordOutput());
    }

    /// <summary>Not in Java: several elements with the same timestamp, and elements of different
    /// keys.</summary>
    [Fact]
    public void TestSameTimestampsAndDifferentKeys()
    {
        using var testHarness = NewTestHarness(0, true, 0, true);
        testHarness.Setup();
        testHarness.Open();

        foreach (string key in new[] { "a", "b" })
        {
            testHarness.ProcessElement1(new TestElem(1, key + 1) { Key = key }, 1);
            testHarness.ProcessElement1(new TestElem(1, key + 2) { Key = key }, 1);
        }
        testHarness.ProcessElement2(new TestElem(1, "a3") { Key = "a" }, 1);
        testHarness.ProcessElement2(new TestElem(1, "a4") { Key = "a" }, 1);

        Assert.Equal(
            new[] { "a1:1 a3:1", "a2:1 a3:1", "a1:1 a4:1", "a2:1 a4:1" },
            testHarness.ExtractOutputValues().Select(pair => $"{pair.F0} {pair.F1}"));
        Assert.Equal(3, testHarness.NumEventTimeTimers()); // one of each side of "a", and one of "b"
        Assert.Equal(3, testHarness.NumKeyedStateEntries());

        testHarness.ProcessBothWatermarks(new Watermark(1));

        Assert.Equal(0, testHarness.NumEventTimeTimers());
        Assert.Equal(0, testHarness.NumKeyedStateEntries());
    }

    /// <summary>Not in Java</summary>
    [Fact]
    public void TestBoundsMustBeInOrder()
    {
        var exception = Assert.Throws<ArgumentException>(() => SetupHarness(1, true, 0, true));

        Assert.StartsWith("lowerBound <= upperBound must be fulfilled", exception.Message);
    }

    private static void AssertOutput<T>(
        IReadOnlyCollection<StreamRecord<T>> expectedOutput, IReadOnlyCollection<object> actualOutput)
    {
        Assert.Equal(expectedOutput.Count, actualOutput.Count);
        Assert.All(expectedOutput, record => Assert.Contains(record, actualOutput));
    }

    private static KeyedTwoInputStreamOperatorTestHarness<string, TestElem, TestElem, JoinedPair>
        NewTestHarness(
            long lowerBound, bool lowerBoundInclusive, long upperBound, bool upperBoundInclusive) =>
        SetupHarness(lowerBound, lowerBoundInclusive, upperBound, upperBoundInclusive, open: false)
            .TestHarness;

    private static JoinTestBuilder SetupHarness(
        long lowerBound,
        bool lowerBoundInclusive,
        long upperBound,
        bool upperBoundInclusive,
        OutputTag<TestElem>? leftLateDataOutputTag = null,
        OutputTag<TestElem>? rightLateDataOutputTag = null,
        ProcessJoinFunction<TestElem, TestElem, JoinedPair>? function = null,
        bool open = true)
    {
        TypeSerializer<TestElem> serializer =
            TypeInformation.Of<TestElem>().CreateSerializer(new SerializerConfigImpl());
        var @operator = new IntervalJoinOperator<string, TestElem, TestElem, JoinedPair>(
            lowerBound,
            upperBound,
            lowerBoundInclusive,
            upperBoundInclusive,
            leftLateDataOutputTag,
            rightLateDataOutputTag,
            serializer,
            serializer,
            function ?? new PassthroughFunction());

        var testHarness =
            new KeyedTwoInputStreamOperatorTestHarness<string, TestElem, TestElem, JoinedPair>(
                @operator, elem => elem.Key, elem => elem.Key, BasicTypeInfo.StringTypeInfo);
        if (open)
        {
            testHarness.Setup();
            testHarness.Open();
        }

        return new JoinTestBuilder(testHarness, @operator);
    }

    private sealed class JoinTestBuilder(
        KeyedTwoInputStreamOperatorTestHarness<string, TestElem, TestElem, JoinedPair> testHarness,
        IntervalJoinOperator<string, TestElem, TestElem, JoinedPair> @operator)
    {
        public KeyedTwoInputStreamOperatorTestHarness<string, TestElem, TestElem, JoinedPair>
            TestHarness => testHarness;

        public JoinTestBuilder ProcessElement1(int ts)
        {
            testHarness.ProcessElement1(CreateStreamRecord(ts, "lhs"));
            return this;
        }

        public JoinTestBuilder ProcessElement2(int ts)
        {
            testHarness.ProcessElement2(CreateStreamRecord(ts, "rhs"));
            return this;
        }

        public JoinTestBuilder FillBothBuffers(int from, int to)
        {
            for (int ts = from; ts <= to; ts++)
            {
                ProcessElement1(ts);
            }

            for (int ts = from; ts <= to; ts++)
            {
                ProcessElement2(ts);
            }
            return this;
        }

        public JoinTestBuilder ProcessBothWatermarks(int ts)
        {
            testHarness.ProcessBothWatermarks(new Watermark(ts));
            return this;
        }

        public JoinTestBuilder ProcessElementsAndWatermarks(int from, int to, bool lhsFasterThanRhs)
        {
            foreach (bool lhs in new[] { lhsFasterThanRhs, !lhsFasterThanRhs })
            {
                for (int i = from; i <= to; i++)
                {
                    if (lhs)
                    {
                        ProcessElement1(i);
                        testHarness.ProcessWatermark1(new Watermark(i));
                    }
                    else
                    {
                        ProcessElement2(i);
                        testHarness.ProcessWatermark2(new Watermark(i));
                    }
                }
            }
            return this;
        }

        public JoinTestBuilder AndExpect(params StreamRecord<JoinedPair>[] elems)
        {
            AssertOutput(elems, testHarness.GetRecordOutput());
            return this;
        }

        public JoinTestBuilder AssertLeftBufferContainsOnly(params long[] timestamps) =>
            AssertContainsOnly(@operator.LeftBuffer, timestamps);

        public JoinTestBuilder AssertRightBufferContainsOnly(params long[] timestamps) =>
            AssertContainsOnly(@operator.RightBuffer, timestamps);

        private JoinTestBuilder AssertContainsOnly(
            IMapState<long, IList<IntervalJoinOperator.BufferEntry<TestElem>>> state, long[] timestamps)
        {
            Assert.Equal(timestamps, state.Keys().Order());
            Assert.All(
                state.Values().SelectMany(entries => entries), entry => Assert.False(entry.HasBeenJoined));
            return this;
        }

        public JoinTestBuilder ExpectLateRecords(
            OutputTag<TestElem> tag, params StreamRecord<TestElem>[] elems)
        {
            AssertOutput(elems, [.. testHarness.GetSideOutput(tag)!]);
            return this;
        }

        public JoinTestBuilder NoLateRecords()
        {
            TestHarnessUtil.AssertNoLateRecords<JoinedPair>(testHarness.Output);
            return this;
        }

        public void Close() => testHarness.Dispose();
    }

    private sealed class SideOutputFunction : ProcessJoinFunction<TestElem, TestElem, JoinedPair>
    {
        public static readonly OutputTag<string> SideOutput = new("side");

        public override void ProcessElement(
            TestElem left, TestElem right, Context ctx, ICollector<JoinedPair> output) =>
            ctx.Output(SideOutput, $"{left} {right}");
    }

    private sealed class PassthroughFunction : ProcessJoinFunction<TestElem, TestElem, JoinedPair>
    {
        public override void ProcessElement(
            TestElem left, TestElem right, Context ctx, ICollector<JoinedPair> output) =>
            output.Collect(new JoinedPair(left, right));
    }

    private sealed class CheckingFunction(
        Action<TestElem, TestElem, ProcessJoinFunction<TestElem, TestElem, JoinedPair>.Context> check)
        : ProcessJoinFunction<TestElem, TestElem, JoinedPair>
    {
        public int NumPairs { get; private set; }

        public override void ProcessElement(
            TestElem left, TestElem right, Context ctx, ICollector<JoinedPair> output)
        {
            check(left, right, ctx);
            NumPairs++;
        }
    }

    private static StreamRecord<JoinedPair> StreamRecordOf(long lhsTs, long rhsTs) =>
        new(new JoinedPair(new TestElem(lhsTs, "lhs"), new TestElem(rhsTs, "rhs")), Math.Max(lhsTs, rhsTs));

    private static StreamRecord<TestElem> CreateStreamRecord(long ts, string source) =>
        new(new TestElem(ts, source), ts);

    public record TestElem(long Ts, string Source)
    {
        public string Key { get; init; } = "key";

        public override string ToString() => Source + ":" + Ts;
    }
}
