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

using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Tests.Streaming.Util;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

using SelectiveReadingTask = TwoInputStreamTask<string, int, string>;

/// <summary>Test selective reading.</summary>
public class StreamTaskSelectiveReadingTest
{
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestAnyOrderedReading(bool prepareDataBeforeProcessing) =>
        TestBase(
            new TestAnyModeReadingStreamOperator("Operator0"),
            prepareDataBeforeProcessing,
            "[Operator0-1]: Hello-1",
            "[Operator0-2]: 1",
            "[Operator0-1]: Hello-2",
            "[Operator0-2]: 2",
            "[Operator0-1]: Hello-3",
            "[Operator0-2]: 3",
            "[Operator0-2]: 4");

    /// <summary>The records arrive while the task is running.</summary>
    [Fact]
    public async Task TestAnyUnorderedReading()
    {
        RunningTask<SelectiveReadingTask> testHarness =
            CreateBuilder(new TestAnyModeReadingStreamOperator("Operator0"))
                .Run(environment => new SelectiveReadingTask(environment));
        testHarness.WaitUntilRunning();
        testHarness.InputGates[0].SendElement(new StreamRecord<string>("Hello-1"), 0);
        testHarness.WaitForInputProcessing();
        SendRemainingRecords(testHarness);
        testHarness.EndInput();
        await testHarness.Completion.OrTimeout();

        Assert.Equal(
            [
                "[Operator0-1]: Hello-1",
                "[Operator0-1]: Hello-2",
                "[Operator0-1]: Hello-3",
                "[Operator0-2]: 1",
                "[Operator0-2]: 2",
                "[Operator0-2]: 3",
                "[Operator0-2]: 4",
            ],
            TestHarnessUtil.GetRawElementsFromOutput<string>(testHarness.Output)
                .Order(StringComparer.Ordinal));
    }

    [Fact]
    public void TestSequentialReading() =>
        TestBase(
            new TestSequentialReadingStreamOperator("Operator0"),
            prepareDataBeforeProcessing: false,
            "[Operator0-1]: Hello-1",
            "[Operator0-1]: Hello-2",
            "[Operator0-1]: Hello-3",
            "[Operator0-2]: 1",
            "[Operator0-2]: 2",
            "[Operator0-2]: 3",
            "[Operator0-2]: 4");

    [Fact]
    public void TestSpecialRuleReading() =>
        TestBase(
            new SpecialRuleReadingStreamOperator("Operator0", 3, 4, 2),
            prepareDataBeforeProcessing: false,
            "[Operator0-1]: Hello-1",
            "[Operator0-1]: Hello-2",
            "[Operator0-2]: 1",
            "[Operator0-2]: 2",
            "[Operator0-1]: Hello-3",
            "[Operator0-2]: 3",
            "[Operator0-2]: 4");

    [Fact]
    public void TestReadFinishedInput()
    {
        var exception = Assert.ThrowsAny<Exception>(
            () => TestBase(new TestReadFinishedInputStreamOperator(), prepareDataBeforeProcessing: false));
        Assert.Contains(
            "all selected inputs are already finished",
            Assert.IsType<IOException>(exception.GetBaseException()).Message);
    }

    private static void TestBase(
        AbstractStreamOperator<string> streamOperator,
        bool prepareDataBeforeProcessing,
        params string[] expectedOutput)
    {
        using StreamTaskMailboxTestHarness<SelectiveReadingTask> testHarness =
            CreateBuilder(streamOperator).Build(environment => new SelectiveReadingTask(environment));
        testHarness.AutoProcess = false;

        testHarness.ProcessElement(new StreamRecord<string>("Hello-1"), 0);
        // process the input to test the listening and blocking logic
        if (!prepareDataBeforeProcessing)
        {
            testHarness.ProcessAll();
        }

        SendRemainingRecords(testHarness);
        testHarness.WaitForTaskCompletion();

        Assert.Equal(
            expectedOutput, TestHarnessUtil.GetRawElementsFromOutput<string>(testHarness.Output));
    }

    private static StreamTaskTestHarnessBuilder CreateBuilder(AbstractStreamOperator<string> streamOperator)
    {
        var chain = new TestChain();
        chain.Main(
                SimpleOperatorFactory.Of(streamOperator),
                StringSerializer.Instance,
                StringSerializer.Instance,
                IntSerializer.Instance)
            .Send();
        return new StreamTaskTestHarnessBuilder(chain)
            .AddInput(StringSerializer.Instance)
            .AddInput(IntSerializer.Instance);
    }

    private static void SendRemainingRecords(StreamTaskTestHarness testHarness)
    {
        testHarness.InputGates[0].SendElement(new StreamRecord<string>("Hello-2"), 0);
        testHarness.InputGates[0].SendElement(new StreamRecord<string>("Hello-3"), 0);
        testHarness.InputGates[1].SendElement(new StreamRecord<int>(1), 0);
        testHarness.InputGates[1].SendElement(new StreamRecord<int>(2), 0);
        testHarness.InputGates[1].SendElement(new StreamRecord<int>(3), 0);
        testHarness.InputGates[1].SendElement(new StreamRecord<int>(4), 0);
    }

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    private abstract class SelectingOperator(string name)
        : AbstractStreamOperator<string>, ITwoInputStreamOperator<string, int, string>, IInputSelectable
    {
        protected InputSelection Selection { get; set; } = InputSelection.First;

        public InputSelection NextSelection() => Selection;

        public virtual void ProcessElement1(StreamRecord<string> element) =>
            Output.Collect(new StreamRecord<string>($"[{name}-1]: {element.Value}"));

        public virtual void ProcessElement2(StreamRecord<int> element) =>
            Output.Collect(new StreamRecord<string>($"[{name}-2]: {element.Value}"));
    }

    /// <summary>A test operator class for any mode reading.</summary>
    private sealed class TestAnyModeReadingStreamOperator : SelectingOperator
    {
        public TestAnyModeReadingStreamOperator(string name)
            : base(name) => Selection = InputSelection.All;
    }

    /// <summary>A test operator class for sequential reading.</summary>
    private sealed class TestSequentialReadingStreamOperator(string name)
        : SelectingOperator(name), IBoundedMultiInput
    {
        public void EndInput(int inputId)
        {
            if (inputId == 1)
            {
                Selection = InputSelection.Second;
            }
        }
    }

    private sealed class SpecialRuleReadingStreamOperator(
        string name, int input1Records, int input2Records, int maxContinuousReadingRecords)
        : SelectingOperator(name), IBoundedMultiInput
    {
        private int _input1ReadingRecords;
        private int _input2ReadingRecords;
        private int _continuousReadingRecords;

        public override void ProcessElement1(StreamRecord<string> element)
        {
            base.ProcessElement1(element);
            _input1ReadingRecords++;
            Selection = HasReadEnough() && _input2ReadingRecords < input2Records
                ? InputSelection.Second
                : InputSelection.First;
        }

        public override void ProcessElement2(StreamRecord<int> element)
        {
            base.ProcessElement2(element);
            _input2ReadingRecords++;
            Selection = HasReadEnough() && _input1ReadingRecords < input1Records
                ? InputSelection.First
                : InputSelection.Second;
        }

        public void EndInput(int inputId) =>
            Selection = inputId == 1 ? InputSelection.Second : InputSelection.First;

        private bool HasReadEnough()
        {
            if (++_continuousReadingRecords < maxContinuousReadingRecords)
            {
                return false;
            }

            _continuousReadingRecords = 0;
            return true;
        }
    }

    private sealed class TestReadFinishedInputStreamOperator()
        : SelectingOperator("test")
    {
        public override void ProcessElement1(StreamRecord<string> element)
        {
        }

        public override void ProcessElement2(StreamRecord<int> element)
        {
        }
    }
}
