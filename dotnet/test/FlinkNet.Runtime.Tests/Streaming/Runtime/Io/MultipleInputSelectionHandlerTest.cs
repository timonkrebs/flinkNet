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

using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.Io;
using Xunit;
using static FlinkNet.Streaming.Runtime.Io.DataInputStatus;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Tests for <see cref="MultipleInputSelectionHandler"/>.</summary>
public class MultipleInputSelectionHandlerTest
{
    [Fact]
    public void TestShouldSetAvailableForAnotherInput()
    {
        InputSelection secondAndThird = new InputSelection.Builder().Select(2).Select(3).Build();

        var selectionHandler =
            new MultipleInputSelectionHandler(new TestInputSelectable { Selection = secondAndThird }, 3);
        selectionHandler.NextSelection();

        Assert.False(selectionHandler.ShouldSetAvailableForAnotherInput());

        selectionHandler.SetUnavailableInput(0);
        Assert.False(selectionHandler.ShouldSetAvailableForAnotherInput());

        selectionHandler.SetUnavailableInput(2);
        Assert.True(selectionHandler.ShouldSetAvailableForAnotherInput());

        selectionHandler.SetAvailableInput(0);
        Assert.True(selectionHandler.ShouldSetAvailableForAnotherInput());

        selectionHandler.SetAvailableInput(2);
        Assert.False(selectionHandler.ShouldSetAvailableForAnotherInput());
    }

    [Fact]
    public void TestLargeInputCount()
    {
        const int inputCount = MultipleInputSelectionHandler.MaxSupportedInputCount;

        var builder = new InputSelection.Builder();
        for (int i = 1; i <= inputCount; i++)
        {
            builder.Select(i);
        }

        var selectionHandler = new MultipleInputSelectionHandler(
            new TestInputSelectable { Selection = builder.Build() }, inputCount);
        selectionHandler.NextSelection();

        for (int i = 0; i < inputCount - 1; i++)
        {
            selectionHandler.SetUnavailableInput(i);
        }

        Assert.True(selectionHandler.IsAnyInputAvailable());

        selectionHandler.SetUnavailableInput(inputCount - 1);
        Assert.False(selectionHandler.IsAnyInputAvailable());

        // Not in Java.
        var exception = Assert.Throws<ArgumentException>(
            () => new MultipleInputSelectionHandler(null, inputCount + 1));
        Assert.Equal(
            "Only up to 63 inputs are supported at once, while encountered 64", exception.Message);
    }

    // Not in Java. There, the task never learns that it has to stop if its last input is STOPPED.
    [Theory]
    [InlineData(EndOfData, EndOfData, EndOfData)]
    [InlineData(EndOfData, Stopped, Stopped)]
    [InlineData(Stopped, EndOfData, Stopped)]
    [InlineData(Stopped, Stopped, Stopped)]
    public void TestStatusWhenAllInputsHaveNoMoreData(
        DataInputStatus first, DataInputStatus second, DataInputStatus expected)
    {
        var selectionHandler = new MultipleInputSelectionHandler(null, 2);

        Assert.Equal(MoreAvailable, selectionHandler.UpdateStatusAndSelection(first, 0));
        Assert.False(selectionHandler.AreAllDataInputsFinished());
        Assert.Equal(expected, selectionHandler.UpdateStatusAndSelection(second, 1));
        Assert.True(selectionHandler.AreAllDataInputsFinished());
        Assert.False(selectionHandler.AreAllInputsFinished());

        Assert.Equal(MoreAvailable, selectionHandler.UpdateStatusAndSelection(EndOfInput, 1));
        Assert.True(selectionHandler.IsInputFinished(1));
        Assert.False(selectionHandler.IsInputFinished(0));
        Assert.Equal(EndOfInput, selectionHandler.UpdateStatusAndSelection(EndOfInput, 0));
        Assert.True(selectionHandler.AreAllInputsFinished());
    }

    // Not in Java.
    [Fact]
    public void TestInputWithoutMoreDataIsReadUntilItsEnd()
    {
        var selectable = new TestInputSelectable { Selection = InputSelection.First };
        var selectionHandler = new MultipleInputSelectionHandler(selectable, 2);
        selectionHandler.NextSelection();
        Assert.Equal(0, selectionHandler.SelectNextInputIndex(0));

        // The operator only selects the second input from now on. The first one still has to end.
        selectable.Selection = InputSelection.Second;
        Assert.Equal(MoreAvailable, selectionHandler.UpdateStatusAndSelection(EndOfData, 0));
        Assert.True(selectionHandler.IsInputSelected(0));
        Assert.True(selectionHandler.IsInputSelected(1));
        Assert.Equal(1, selectionHandler.SelectNextInputIndex(0));
        Assert.Equal(0, selectionHandler.SelectNextInputIndex(1));

        Assert.Equal(MoreAvailable, selectionHandler.UpdateStatusAndSelection(EndOfInput, 0));
        Assert.False(selectionHandler.IsInputSelected(0));
        Assert.Equal(1, selectionHandler.SelectNextInputIndex(1));

        // Once no input has data, the operator is not asked anymore.
        selectable.Selection = null;
        Assert.Equal(EndOfData, selectionHandler.UpdateStatusAndSelection(EndOfData, 1));
        Assert.Equal(EndOfInput, selectionHandler.UpdateStatusAndSelection(EndOfInput, 1));
    }

    // Not in Java.
    [Fact]
    public void TestSelectingFinishedInputFails()
    {
        var selectionHandler = new MultipleInputSelectionHandler(
            new TestInputSelectable { Selection = InputSelection.First }, 2);

        Assert.Equal(MoreAvailable, selectionHandler.UpdateStatusAndSelection(EndOfData, 0));
        var exception = Assert.Throws<IOException>(
            () => selectionHandler.UpdateStatusAndSelection(EndOfInput, 0));
        Assert.Equal(
            "Can not make a progress: all selected inputs are already finished", exception.Message);
    }

    // Not in Java.
    [Fact]
    public void TestUnavailableInput()
    {
        var selectionHandler = new MultipleInputSelectionHandler(null, 2);

        Assert.Equal(MoreAvailable, selectionHandler.UpdateStatusAndSelection(NothingAvailable, 0));
        Assert.Equal(1, selectionHandler.SelectNextInputIndex(1));
        Assert.Equal(NothingAvailable, selectionHandler.UpdateStatusAndSelection(NothingAvailable, 1));
        Assert.Equal(InputSelection.NoneAvailable, selectionHandler.SelectNextInputIndex(1));

        Assert.Throws<InvalidOperationException>(
            () => selectionHandler.UpdateStatusAndSelection(MoreAvailable, 0));
        Assert.Throws<NotSupportedException>(
            () => selectionHandler.UpdateStatusAndSelection(EndOfRecovery, 0));

        selectionHandler.SetAvailableInput(0);
        Assert.Equal(MoreAvailable, selectionHandler.UpdateStatusAndSelection(MoreAvailable, 0));
        Assert.Equal(0, selectionHandler.SelectNextInputIndex(0));
    }

    private sealed class TestInputSelectable : IInputSelectable
    {
        public InputSelection? Selection { get; set; }

        public InputSelection NextSelection() =>
            Selection ?? throw new InvalidOperationException("The selection is not needed anymore.");
    }
}
