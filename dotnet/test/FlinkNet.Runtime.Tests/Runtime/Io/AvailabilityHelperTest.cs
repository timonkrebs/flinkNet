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

using FlinkNet.Runtime.Io;
using Xunit;

namespace FlinkNet.Tests.Runtime.Io;

/// <summary>Tests for <see cref="AvailabilityHelper"/> and <see cref="IAvailabilityProvider"/>.</summary>
public class AvailabilityHelperTest
{
    private readonly AvailabilityHelper _helper = new();

    [Fact]
    public void TestIsUnavailableAtFirst()
    {
        Assert.False(_helper.IsAvailable());
        Assert.False(_helper.IsApproximatelyAvailable());
        Assert.False(_helper.GetAvailableFuture().IsCompleted);
        Assert.Equal("UNAVAILABLE", _helper.ToString());
    }

    [Fact]
    public void TestResetAvailable()
    {
        _helper.ResetAvailable();

        Assert.True(_helper.IsAvailable());
        Assert.True(_helper.IsApproximatelyAvailable());
        Assert.Same(IAvailabilityProvider.Available, _helper.GetAvailableFuture());
        Assert.Equal("AVAILABLE", _helper.ToString());
        Assert.Null(_helper.GetUnavailableToResetAvailable());
    }

    [Fact]
    public void TestResetUnavailable()
    {
        Task future = _helper.GetAvailableFuture();

        // it is unavailable already, so others must not wait for a future that nobody completes
        _helper.ResetUnavailable();
        Assert.Same(future, _helper.GetAvailableFuture());

        _helper.ResetAvailable();
        _helper.ResetUnavailable();
        Assert.False(_helper.IsAvailable());
        Assert.NotSame(future, _helper.GetAvailableFuture());
    }

    [Fact]
    public void TestGetUnavailableToResetAvailable()
    {
        Task future = _helper.GetAvailableFuture();

        TaskCompletionSource? toNotify = _helper.GetUnavailableToResetAvailable();
        Assert.True(_helper.IsAvailable());
        Assert.False(future.IsCompleted);

        Assert.True(toNotify?.TrySetResult());
        Assert.True(future.IsCompletedSuccessfully);
    }

    [Fact]
    public void TestGetUnavailableToResetUnavailable()
    {
        Task future = _helper.GetAvailableFuture();

        TaskCompletionSource? toNotify = _helper.GetUnavailableToResetUnavailable();
        Assert.False(_helper.IsAvailable());
        Assert.NotSame(future, _helper.GetAvailableFuture());

        Assert.True(toNotify?.TrySetResult());
        Assert.True(future.IsCompletedSuccessfully);
        Assert.False(_helper.IsAvailable());

        _helper.ResetAvailable();
        Assert.Null(_helper.GetUnavailableToResetUnavailable());
        Assert.False(_helper.IsAvailable());
    }

    /// <summary>The future of a provider may be completed before the provider itself changes its
    /// state.</summary>
    [Fact]
    public void TestApproximateAvailability()
    {
        var future = new TaskCompletionSource();
        IAvailabilityProvider provider = new TestProvider(future.Task);
        Assert.False(provider.IsAvailable());

        future.SetResult();
        Assert.True(provider.IsAvailable());
        Assert.False(provider.IsApproximatelyAvailable());
    }

    [Fact]
    public void TestAnd()
    {
        var other = new AvailabilityHelper();
        Task both = _helper.And(other);

        Complete(_helper);
        Assert.False(both.IsCompleted);
        Complete(other);
        Assert.True(both.IsCompletedSuccessfully);

        Assert.Same(IAvailabilityProvider.Available, _helper.And(other));
        other.ResetUnavailable();
        Assert.Same(other.GetAvailableFuture(), _helper.And(other));
        Assert.Same(other.GetAvailableFuture(), other.And(_helper));
    }

    [Fact]
    public void TestOr()
    {
        var other = new AvailabilityHelper();
        Task any = _helper.Or(other);
        Assert.False(any.IsCompleted);

        Complete(other);
        Assert.True(any.IsCompletedSuccessfully);

        Assert.Same(IAvailabilityProvider.Available, _helper.Or(other));
        Assert.Same(IAvailabilityProvider.Available, other.Or(_helper));
    }

    /// <summary>As in Java, the thread that completes a future also runs what follows, so the reaction is
    /// immediate.</summary>
    [Fact]
    public void TestContinuationsRunInCompletingThread()
    {
        Thread? continuationThread = null;
        _helper.GetAvailableFuture().ContinueWith(
            _ => continuationThread = Thread.CurrentThread, TaskContinuationOptions.ExecuteSynchronously);

        Complete(_helper);

        Assert.Same(Thread.CurrentThread, continuationThread);
    }

    private static void Complete(AvailabilityHelper helper) =>
        helper.GetUnavailableToResetAvailable()?.TrySetResult();

    private sealed class TestProvider(Task future) : IAvailabilityProvider
    {
        public Task GetAvailableFuture() => future;
    }
}
