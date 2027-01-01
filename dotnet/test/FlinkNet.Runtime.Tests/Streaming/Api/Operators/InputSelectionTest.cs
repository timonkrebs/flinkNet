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
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Tests for <see cref="InputSelection"/>.</summary>
public class InputSelectionTest
{
    [Fact]
    public void TestIsInputSelected()
    {
        Assert.False(Select().IsInputSelected(1));
        Assert.False(Select(2).IsInputSelected(1));

        Assert.True(Select(1).IsInputSelected(1));
        Assert.True(Select(1, 2).IsInputSelected(1));
        Assert.True(Select(-1).IsInputSelected(1));

        Assert.True(Select(64).IsInputSelected(64));
    }

    [Fact]
    public void TestInputSelectionNormalization()
    {
        Assert.True(InputSelection.All.AreAllInputsSelected());

        Assert.False(Select(1, 2).AreAllInputsSelected());
        Assert.True(SelectOutOf(2, 1, 2).AreAllInputsSelected());

        Assert.False(Select(1, 2, 3).AreAllInputsSelected());
        Assert.True(SelectOutOf(3, 1, 2, 3).AreAllInputsSelected());

        Assert.False(Select(1, 3).AreAllInputsSelected());
        Assert.False(SelectOutOf(3, 1, 3).AreAllInputsSelected());

        Assert.False(InputSelection.First.AreAllInputsSelected());
        Assert.False(InputSelection.Second.AreAllInputsSelected());
    }

    // Not in Java: there, a selection of all 64 inputs is not recognized, and an input 64 that doesn't exist
    // is accepted.
    [Fact]
    public void TestInputSelectionNormalizationOf64Inputs()
    {
        int[] all = [.. Enumerable.Range(1, 64)];
        Assert.True(SelectOutOf(64, all).AreAllInputsSelected());
        Assert.False(SelectOutOf(64, all[1..]).AreAllInputsSelected());
        Assert.True(SelectOutOf(63, all[..63]).AreAllInputsSelected());
        Assert.Throws<ArgumentException>(() => SelectOutOf(63, 64));
    }

    [Fact]
    public void TestInputSelectionNormalizationOverflow() =>
        Assert.Throws<ArgumentException>(() => SelectOutOf(2, 3));

    [Fact]
    public void TestFairSelectNextIndexOutOf2()
    {
        Assert.Equal(1, InputSelection.All.FairSelectNextIndexOutOf2(3, 0));
        Assert.Equal(0, Select(1, 2).FairSelectNextIndexOutOf2(3, 1));

        Assert.Equal(1, InputSelection.All.FairSelectNextIndexOutOf2(2, 0));
        Assert.Equal(1, InputSelection.All.FairSelectNextIndexOutOf2(2, 1));
        Assert.Equal(0, InputSelection.All.FairSelectNextIndexOutOf2(1, 0));
        Assert.Equal(0, InputSelection.All.FairSelectNextIndexOutOf2(1, 1));
        Assert.Equal(InputSelection.NoneAvailable, InputSelection.All.FairSelectNextIndexOutOf2(0, 0));
        Assert.Equal(InputSelection.NoneAvailable, InputSelection.All.FairSelectNextIndexOutOf2(0, 1));

        Assert.Equal(0, InputSelection.First.FairSelectNextIndexOutOf2(1, 0));
        Assert.Equal(0, InputSelection.First.FairSelectNextIndexOutOf2(3, 0));
        Assert.Equal(InputSelection.NoneAvailable, InputSelection.First.FairSelectNextIndexOutOf2(2, 0));
        Assert.Equal(InputSelection.NoneAvailable, InputSelection.First.FairSelectNextIndexOutOf2(0, 0));

        Assert.Equal(1, InputSelection.Second.FairSelectNextIndexOutOf2(2, 1));
        Assert.Equal(1, InputSelection.Second.FairSelectNextIndexOutOf2(3, 1));
        Assert.Equal(InputSelection.NoneAvailable, InputSelection.Second.FairSelectNextIndexOutOf2(1, 1));
        Assert.Equal(InputSelection.NoneAvailable, InputSelection.Second.FairSelectNextIndexOutOf2(0, 1));
    }

    [Fact]
    public void TestFairSelectNextIndexWithAllInputsSelected()
    {
        Assert.Equal(1, InputSelection.All.FairSelectNextIndex(7, 0));
        Assert.Equal(2, InputSelection.All.FairSelectNextIndex(7, 1));
        Assert.Equal(0, InputSelection.All.FairSelectNextIndex(7, 2));
        Assert.Equal(1, InputSelection.All.FairSelectNextIndex(7, 0));
        Assert.Equal(InputSelection.NoneAvailable, InputSelection.All.FairSelectNextIndex(0, 2));

        Assert.Equal(11, InputSelection.All.FairSelectNextIndex(-1, 10));
        Assert.Equal(0, InputSelection.All.FairSelectNextIndex(-1, 63));
        Assert.Equal(0, InputSelection.All.FairSelectNextIndex(-1, 158));
    }

    [Theory]
    [InlineData(0, 2)]
    [InlineData(1, 2)]
    [InlineData(2, 4)]
    [InlineData(3, 4)]
    [InlineData(4, 7)]
    [InlineData(5, 7)]
    [InlineData(6, 7)]
    [InlineData(7, 2)]
    [InlineData(8, 2)]
    [InlineData(158, 2)]
    public void TestFairSelectNextIndexWithSomeInputsSelected(int lastReadInputIndex, int expected)
    {
        // combination of selection and availability is supposed to be 3, 5, 8:
        InputSelection selection = Select(2, 3, 4, 5, 8);
        long availableInputs = Select(3, 5, 6, 8).InputMask;

        Assert.Equal(expected, selection.FairSelectNextIndex(availableInputs, lastReadInputIndex));
        Assert.Equal(InputSelection.NoneAvailable, selection.FairSelectNextIndex(0, lastReadInputIndex));
        Assert.Equal(InputSelection.NoneAvailable, Select().FairSelectNextIndex(-1, lastReadInputIndex));
    }

    [Fact]
    public void TestUnsupportedFairSelectNextIndexOutOf2() =>
        Assert.Throws<NotSupportedException>(() => InputSelection.All.FairSelectNextIndexOutOf2(7, 0));

    // Not in Java.
    [Fact]
    public void TestEquality()
    {
        Assert.True(InputSelection.First.Equals(Select(1)));
        Assert.Equal(InputSelection.First.GetHashCode(), Select(1).GetHashCode());
        Assert.False(InputSelection.First.Equals(InputSelection.Second));
        Assert.False(InputSelection.First.Equals(null));
        Assert.Equal("5", Select(1, 3).ToString());
    }

    /// <summary>Tests for <see cref="InputSelection.Builder"/>.</summary>
    public class BuilderTest
    {
        [Fact]
        public void TestSelect()
        {
            Assert.Equal(1L, Select(1).InputMask);
            Assert.Equal(7L, Select(1, 2, 3).InputMask);

            Assert.Equal(long.MinValue, Select(64).InputMask);
            Assert.Equal(-1L, Select(-1).InputMask);
        }

        [Fact]
        public void TestIllegalInputId1() => Assert.Throws<ArgumentException>(() => Select(-2));

        [Fact]
        public void TestIllegalInputId2() => Assert.Throws<ArgumentException>(() => Select(65));

        // Not in Java.
        [Fact]
        public void TestFrom()
        {
            InputSelection first = Select(1);
            Assert.Equal(5L, InputSelection.Builder.From(first).Select(3).Build().InputMask);
            Assert.Equal(1L, first.InputMask);
        }
    }

    private static InputSelection Select(params int[] inputIds) => CreateBuilder(inputIds).Build();

    private static InputSelection SelectOutOf(int inputCount, params int[] inputIds) =>
        CreateBuilder(inputIds).Build(inputCount);

    private static InputSelection.Builder CreateBuilder(int[] inputIds)
    {
        var builder = new InputSelection.Builder();
        foreach (int inputId in inputIds)
        {
            builder.Select(inputId);
        }

        return builder;
    }
}
