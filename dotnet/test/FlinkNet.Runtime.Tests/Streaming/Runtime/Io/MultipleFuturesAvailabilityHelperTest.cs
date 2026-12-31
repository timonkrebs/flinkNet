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

using FlinkNet.Streaming.Runtime.Io;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io;

/// <summary>Tests for <see cref="MultipleFuturesAvailabilityHelper"/>. Not in Java.</summary>
public class MultipleFuturesAvailabilityHelperTest
{
    private readonly MultipleFuturesAvailabilityHelper _helper = new(2);

    [Fact]
    public void TestIsAvailableWhenAnyFutureIs()
    {
        var first = new TaskCompletionSource();
        var second = new TaskCompletionSource();
        _helper.AnyOf(0, first.Task);
        _helper.AnyOf(1, second.Task);
        Task available = _helper.GetAvailableFuture();
        Assert.False(available.IsCompleted);

        // The future is only replaced if it is completed.
        _helper.ResetToUnavailable();
        Assert.Same(available, _helper.GetAvailableFuture());

        second.SetResult();
        Assert.True(available.IsCompleted);
        _helper.ResetToUnavailable();
        available = _helper.GetAvailableFuture();
        Assert.False(available.IsCompleted);

        first.SetResult();
        Assert.True(available.IsCompleted);
    }

    /// <summary>An input that rarely gets data must not collect more and more continuations.</summary>
    [Fact]
    public void TestOnlyWaitsForOneFutureOfEachInput()
    {
        var first = new TaskCompletionSource();
        var ignored = new TaskCompletionSource();
        _helper.AnyOf(0, first.Task);
        _helper.AnyOf(0, ignored.Task);
        ignored.SetResult();
        Assert.False(_helper.GetAvailableFuture().IsCompleted);

        first.SetResult();
        Assert.True(_helper.GetAvailableFuture().IsCompleted);

        // Now there is room for the next one.
        _helper.ResetToUnavailable();
        var next = new TaskCompletionSource();
        _helper.AnyOf(0, next.Task);
        Assert.False(_helper.GetAvailableFuture().IsCompleted);
        next.SetResult();
        Assert.True(_helper.GetAvailableFuture().IsCompleted);
    }
}
