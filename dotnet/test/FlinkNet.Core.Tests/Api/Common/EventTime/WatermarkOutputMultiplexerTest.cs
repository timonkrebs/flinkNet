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

using FlinkNet.Api.Common.EventTime;
using Xunit;

namespace FlinkNet.Tests.Api.Common.EventTime;

/// <summary>Tests for the <see cref="WatermarkOutputMultiplexer"/>.</summary>
public class WatermarkOutputMultiplexerTest
{
    [Fact]
    public void SingleImmediateWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput = CreateImmediateOutput(multiplexer);

        watermarkOutput.EmitWatermark(new Watermark(0));

        Assert.Equal(new Watermark(0), underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void SingleImmediateIdleness()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput = CreateImmediateOutput(multiplexer);

        watermarkOutput.MarkIdle();

        Assert.Null(underlyingWatermarkOutput.LastWatermark);
        Assert.True(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void SingleImmediateWatermarkAfterIdleness()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput = CreateImmediateOutput(multiplexer);

        watermarkOutput.MarkIdle();
        Assert.True(underlyingWatermarkOutput.IsIdle);

        watermarkOutput.EmitWatermark(new Watermark(0));

        Assert.Equal(new Watermark(0), underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void MultipleImmediateWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput1 = CreateImmediateOutput(multiplexer);
        IWatermarkOutput watermarkOutput2 = CreateImmediateOutput(multiplexer);
        IWatermarkOutput watermarkOutput3 = CreateImmediateOutput(multiplexer);

        watermarkOutput1.EmitWatermark(new Watermark(2));
        watermarkOutput2.EmitWatermark(new Watermark(5));
        watermarkOutput3.MarkIdle();

        Assert.Equal(new Watermark(2), underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void WhenImmediateOutputBecomesIdleWatermarkAdvances()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput1 = CreateImmediateOutput(multiplexer);
        IWatermarkOutput watermarkOutput2 = CreateImmediateOutput(multiplexer);

        watermarkOutput1.EmitWatermark(new Watermark(2));
        watermarkOutput2.EmitWatermark(new Watermark(5));

        Assert.Equal(new Watermark(2), underlyingWatermarkOutput.LastWatermark);

        watermarkOutput1.MarkIdle();

        Assert.Equal(new Watermark(5), underlyingWatermarkOutput.LastWatermark);
    }

    [Fact]
    public void WhenAllImmediateOutputsBecomeIdleWatermarkAdvances()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput1 = CreateImmediateOutput(multiplexer);
        IWatermarkOutput watermarkOutput2 = CreateImmediateOutput(multiplexer);

        watermarkOutput1.EmitWatermark(new Watermark(5));
        watermarkOutput2.EmitWatermark(new Watermark(2));

        Assert.Equal(new Watermark(2), underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);

        // No race condition between watermarkOutput1 and watermarkOutput2.
        // Even if watermarkOutput1 becomes idle first, the final result is 5.
        watermarkOutput1.MarkIdle();
        watermarkOutput2.MarkIdle();

        Assert.Equal(new Watermark(5), underlyingWatermarkOutput.LastWatermark);
        Assert.True(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void WhenAllDeferredOutputsEmitAndIdleWatermarkAdvances()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput1 = CreateDeferredOutput(multiplexer);
        IWatermarkOutput watermarkOutput2 = CreateDeferredOutput(multiplexer);

        // Both emitting a watermark and becoming idle happen in the same invocation
        watermarkOutput1.EmitWatermark(new Watermark(5));
        watermarkOutput1.MarkIdle();
        // Both emitting a watermark and becoming idle happen in the same invocation
        watermarkOutput2.EmitWatermark(new Watermark(2));
        watermarkOutput2.MarkIdle();

        Assert.Null(underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);

        multiplexer.OnPeriodicEmit();

        Assert.Equal(new Watermark(5), underlyingWatermarkOutput.LastWatermark);
        Assert.True(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void CombinedWatermarkDoesNotRegressWhenIdleOutputRegresses()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput1 = CreateImmediateOutput(multiplexer);
        IWatermarkOutput watermarkOutput2 = CreateImmediateOutput(multiplexer);

        watermarkOutput1.EmitWatermark(new Watermark(2));
        watermarkOutput2.EmitWatermark(new Watermark(5));
        watermarkOutput1.MarkIdle();

        Assert.Equal(new Watermark(5), underlyingWatermarkOutput.LastWatermark);

        watermarkOutput1.EmitWatermark(new Watermark(3));

        Assert.Equal(new Watermark(5), underlyingWatermarkOutput.LastWatermark);
    }

    /// <summary>
    /// This test makes sure that we don't output any update if there are zero outputs. Due to how aggregation
    /// of deferred updates in the KafkaConsumer works we had a bug there that caused a long.MaxValue
    /// watermark to be emitted in case of zero partitions.
    ///
    /// <para>Additionally it verifies that the combined output is not IDLE during the initial phase when
    /// there are no splits assigned and the combined watermark is at its initial value.</para>
    /// </summary>
    [Fact]
    public void NoCombinedDeferredUpdateWhenWeHaveZeroOutputs()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        multiplexer.OnPeriodicEmit();

        Assert.Null(underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void DeferredOutputDoesNotImmediatelyAdvanceWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput1 = CreateDeferredOutput(multiplexer);
        IWatermarkOutput watermarkOutput2 = CreateDeferredOutput(multiplexer);

        watermarkOutput1.EmitWatermark(new Watermark(0));
        watermarkOutput2.EmitWatermark(new Watermark(1));

        Assert.Null(underlyingWatermarkOutput.LastWatermark);

        multiplexer.OnPeriodicEmit();

        Assert.Equal(new Watermark(0), underlyingWatermarkOutput.LastWatermark);
    }

    [Fact]
    public void SingleDeferredWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput = CreateDeferredOutput(multiplexer);

        watermarkOutput.EmitWatermark(new Watermark(0));
        multiplexer.OnPeriodicEmit();

        Assert.Equal(new Watermark(0), underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void SingleDeferredIdleness()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput = CreateDeferredOutput(multiplexer);

        watermarkOutput.MarkIdle();
        multiplexer.OnPeriodicEmit();

        Assert.Null(underlyingWatermarkOutput.LastWatermark);
        Assert.True(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void SingleDeferredWatermarkAfterIdleness()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput = CreateDeferredOutput(multiplexer);

        watermarkOutput.MarkIdle();
        multiplexer.OnPeriodicEmit();

        Assert.True(underlyingWatermarkOutput.IsIdle);

        watermarkOutput.EmitWatermark(new Watermark(0));
        multiplexer.OnPeriodicEmit();

        Assert.Equal(new Watermark(0), underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void MultipleDeferredWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput watermarkOutput1 = CreateDeferredOutput(multiplexer);
        IWatermarkOutput watermarkOutput2 = CreateDeferredOutput(multiplexer);
        IWatermarkOutput watermarkOutput3 = CreateDeferredOutput(multiplexer);

        watermarkOutput1.EmitWatermark(new Watermark(2));
        watermarkOutput2.EmitWatermark(new Watermark(5));
        watermarkOutput3.MarkIdle();

        multiplexer.OnPeriodicEmit();

        Assert.Equal(new Watermark(2), underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);
    }

    [Fact]
    public void ImmediateUpdatesTakeDeferredUpdatesIntoAccount()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        IWatermarkOutput immediateOutput = CreateImmediateOutput(multiplexer);
        IWatermarkOutput deferredOutput = CreateDeferredOutput(multiplexer);

        deferredOutput.EmitWatermark(new Watermark(5));

        Assert.Null(underlyingWatermarkOutput.LastWatermark);

        immediateOutput.EmitWatermark(new Watermark(2));

        Assert.Equal(new Watermark(2), underlyingWatermarkOutput.LastWatermark);
    }

    [Fact]
    public void ImmediateUpdateOnSameOutputAsDeferredUpdateDoesNotRegress()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        const string id = "test-id";
        multiplexer.RegisterNewOutput(id);
        IWatermarkOutput immediateOutput = multiplexer.GetImmediateOutput(id);
        IWatermarkOutput deferredOutput = multiplexer.GetDeferredOutput(id);

        deferredOutput.EmitWatermark(new Watermark(5));
        multiplexer.OnPeriodicEmit();

        Assert.Equal(new Watermark(5), underlyingWatermarkOutput.LastWatermark);

        immediateOutput.EmitWatermark(new Watermark(2));

        Assert.Equal(new Watermark(5), underlyingWatermarkOutput.LastWatermark);

        multiplexer.OnPeriodicEmit();
        Assert.Equal(new Watermark(5), underlyingWatermarkOutput.LastWatermark);
    }

    [Fact]
    public void LowerImmediateUpdateOnSameOutputDoesNotEmitCombinedUpdate()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        const string id = "1234-test";
        multiplexer.RegisterNewOutput(id);
        IWatermarkOutput immediateOutput = multiplexer.GetImmediateOutput(id);
        IWatermarkOutput deferredOutput = multiplexer.GetDeferredOutput(id);

        deferredOutput.EmitWatermark(new Watermark(5));
        immediateOutput.EmitWatermark(new Watermark(2));

        Assert.Null(underlyingWatermarkOutput.LastWatermark);
    }

    [Fact]
    public void TestRemoveUnblocksWatermarks()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        const long lowTimestamp = 156765L;
        const long highTimestamp = lowTimestamp + 10;

        multiplexer.RegisterNewOutput("lower");
        multiplexer.RegisterNewOutput("higher");
        multiplexer.GetImmediateOutput("lower").EmitWatermark(new Watermark(lowTimestamp));

        multiplexer.UnregisterOutput("lower");
        multiplexer.GetImmediateOutput("higher").EmitWatermark(new Watermark(highTimestamp));

        Assert.Equal(highTimestamp, underlyingWatermarkOutput.LastWatermark?.Timestamp);
    }

    [Fact]
    public void TestRemoveOfLowestDoesNotImmediatelyAdvanceWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        const long lowTimestamp = -4343L;
        const long highTimestamp = lowTimestamp + 10;

        multiplexer.RegisterNewOutput("lower");
        multiplexer.RegisterNewOutput("higher");
        multiplexer.GetImmediateOutput("lower").EmitWatermark(new Watermark(lowTimestamp));
        multiplexer.GetImmediateOutput("higher").EmitWatermark(new Watermark(highTimestamp));

        multiplexer.UnregisterOutput("lower");

        Assert.Equal(lowTimestamp, underlyingWatermarkOutput.LastWatermark?.Timestamp);
    }

    [Fact]
    public void TestRemoveOfHighestDoesNotRetractWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        const long lowTimestamp = 1L;
        const long highTimestamp = 2L;

        multiplexer.RegisterNewOutput("higher");
        multiplexer.GetImmediateOutput("higher").EmitWatermark(new Watermark(highTimestamp));
        multiplexer.UnregisterOutput("higher");

        multiplexer.RegisterNewOutput("lower");
        multiplexer.GetImmediateOutput("lower").EmitWatermark(new Watermark(lowTimestamp));

        Assert.Equal(highTimestamp, underlyingWatermarkOutput.LastWatermark?.Timestamp);
    }

    [Fact]
    public void TestRemoveRegisteredReturnValue()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        multiplexer.RegisterNewOutput("does-exist");

        bool unregistered = multiplexer.UnregisterOutput("does-exist");

        Assert.True(unregistered);
    }

    [Fact]
    public void TestRemoveNotRegisteredReturnValue()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        bool unregistered = multiplexer.UnregisterOutput("does-not-exist");

        Assert.False(unregistered);
    }

    [Fact]
    public void TestNotEmittingIdleAfterAllSplitsRemoved()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);

        var emittedWatermark = new Watermark(1);
        string id = Guid.NewGuid().ToString();
        multiplexer.RegisterNewOutput(id);
        IWatermarkOutput immediateOutput = multiplexer.GetImmediateOutput(id);
        immediateOutput.EmitWatermark(emittedWatermark);
        multiplexer.UnregisterOutput(id);

        multiplexer.OnPeriodicEmit();
        Assert.Equal(emittedWatermark, underlyingWatermarkOutput.LastWatermark);
        Assert.False(underlyingWatermarkOutput.IsIdle);
    }

    // ------------------------------------------------------------------------

    [Fact]
    public void TestRegisterTwice()
    {
        var multiplexer = new WatermarkOutputMultiplexer(new TestingWatermarkOutput());
        multiplexer.RegisterNewOutput("a");

        var e = Assert.Throws<InvalidOperationException>(() => multiplexer.RegisterNewOutput("a"));
        Assert.Equal("Already contains an output for ID a", e.Message);

        // after it was removed, there can be a new one
        Assert.True(multiplexer.UnregisterOutput("a"));
        multiplexer.RegisterNewOutput("a");
    }

    [Fact]
    public void TestUnknownOutput()
    {
        var multiplexer = new WatermarkOutputMultiplexer(new TestingWatermarkOutput());

        var immediate = Assert.Throws<ArgumentException>(() => multiplexer.GetImmediateOutput("a"));
        Assert.StartsWith("no output registered under id a", immediate.Message);
        var deferred = Assert.Throws<ArgumentException>(() => multiplexer.GetDeferredOutput("a"));
        Assert.StartsWith("no output registered under id a", deferred.Message);
    }

    /// <summary>The underlying output only hears of a change, but of an idle output every time.</summary>
    [Fact]
    public void TestCallsOfUnderlyingOutput()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        IWatermarkOutput watermarkOutput = CreateImmediateOutput(multiplexer);

        watermarkOutput.EmitWatermark(new Watermark(5));
        watermarkOutput.EmitWatermark(new Watermark(5));
        watermarkOutput.EmitWatermark(new Watermark(4));
        multiplexer.OnPeriodicEmit();
        Assert.Equal(["5"], underlyingWatermarkOutput.Calls);

        watermarkOutput.MarkIdle();
        multiplexer.OnPeriodicEmit();
        Assert.Equal(["5", "idle", "idle"], underlyingWatermarkOutput.Calls);

        // the output is active again, but there is nothing to emit until the watermark advances
        watermarkOutput.EmitWatermark(new Watermark(5));
        multiplexer.OnPeriodicEmit();
        watermarkOutput.MarkIdle();
        watermarkOutput.MarkActive();
        multiplexer.OnPeriodicEmit();
        Assert.Equal(["5", "idle", "idle", "idle"], underlyingWatermarkOutput.Calls);
        watermarkOutput.EmitWatermark(new Watermark(6));
        Assert.Equal(["5", "idle", "idle", "idle", "6"], underlyingWatermarkOutput.Calls);
    }

    /// <summary>An output that becomes active again holds back the watermark.</summary>
    [Fact]
    public void TestActiveOutputHoldsBackWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        IWatermarkOutput immediate = CreateImmediateOutput(multiplexer);
        IWatermarkOutput deferred = CreateDeferredOutput(multiplexer);

        deferred.EmitWatermark(new Watermark(1));
        deferred.MarkIdle();
        immediate.EmitWatermark(new Watermark(3));
        Assert.Equal(["3"], underlyingWatermarkOutput.Calls);

        deferred.MarkActive();
        immediate.EmitWatermark(new Watermark(9));
        Assert.Equal(["3"], underlyingWatermarkOutput.Calls);

        deferred.EmitWatermark(new Watermark(7));
        Assert.Equal(["3"], underlyingWatermarkOutput.Calls);
        multiplexer.OnPeriodicEmit();
        Assert.Equal(["3", "7"], underlyingWatermarkOutput.Calls);
    }

    /// <summary>Every change of an immediate output except for a lower watermark also combines the updates of
    /// the deferred outputs.</summary>
    [Fact]
    public void TestImmediateOutputCombinesDeferredUpdates()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        IWatermarkOutput immediate = CreateImmediateOutput(multiplexer);
        IWatermarkOutput deferred = CreateDeferredOutput(multiplexer);
        immediate.EmitWatermark(new Watermark(9));

        deferred.EmitWatermark(new Watermark(1));
        immediate.MarkIdle();
        Assert.Equal(["1"], underlyingWatermarkOutput.Calls);

        deferred.EmitWatermark(new Watermark(2));
        immediate.MarkActive();
        Assert.Equal(["1", "2"], underlyingWatermarkOutput.Calls);

        deferred.EmitWatermark(new Watermark(3));
        immediate.EmitWatermark(new Watermark(8));
        Assert.Equal(["1", "2"], underlyingWatermarkOutput.Calls);
        immediate.EmitWatermark(new Watermark(10));
        Assert.Equal(["1", "2", "3"], underlyingWatermarkOutput.Calls);
    }

    /// <summary>If all outputs are idle and then removed, the underlying output stays idle.</summary>
    [Fact]
    public void TestIdleAfterAllOutputsAreRemoved()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        multiplexer.RegisterNewOutput("a");
        multiplexer.GetImmediateOutput("a").EmitWatermark(new Watermark(5));
        multiplexer.GetImmediateOutput("a").MarkIdle();

        multiplexer.UnregisterOutput("a");
        multiplexer.OnPeriodicEmit();

        Assert.Equal(["5", "idle", "idle"], underlyingWatermarkOutput.Calls);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestUpdateListener(bool immediate)
    {
        var multiplexer = new WatermarkOutputMultiplexer(new TestingWatermarkOutput());
        var listener = new RecordingListener();
        multiplexer.RegisterNewOutput("a", listener);
        IWatermarkOutput watermarkOutput =
            immediate ? multiplexer.GetImmediateOutput("a") : multiplexer.GetDeferredOutput("a");

        watermarkOutput.EmitWatermark(new Watermark(5));
        watermarkOutput.EmitWatermark(new Watermark(5));
        watermarkOutput.EmitWatermark(new Watermark(4));
        watermarkOutput.MarkIdle();
        watermarkOutput.MarkActive();
        multiplexer.OnPeriodicEmit();

        Assert.Equal(["active", "5", "active", "active", "idle", "active"], listener.Calls);
    }

    /// <summary>A watermark that the listener sets while it is notified of a lower one is kept.</summary>
    [Fact]
    public void TestListenerSetsHigherWatermark()
    {
        var underlyingWatermarkOutput = new TestingWatermarkOutput();
        var multiplexer = new WatermarkOutputMultiplexer(underlyingWatermarkOutput);
        var listener = new RecordingListener();
        multiplexer.RegisterNewOutput("a", listener);
        IWatermarkOutput watermarkOutput = multiplexer.GetDeferredOutput("a");
        listener.OnWatermark = watermark =>
        {
            if (watermark < 7)
            {
                watermarkOutput.EmitWatermark(new Watermark(7));
            }
        };

        watermarkOutput.EmitWatermark(new Watermark(5));
        multiplexer.OnPeriodicEmit();

        Assert.Equal(["7"], underlyingWatermarkOutput.Calls);
    }

    private sealed class RecordingListener : WatermarkOutputMultiplexer.IWatermarkUpdateListener
    {
        public Action<long>? OnWatermark { get; set; }

        public List<string> Calls { get; } = [];

        public void OnWatermarkUpdate(long watermark)
        {
            Calls.Add($"{watermark}");
            OnWatermark?.Invoke(watermark);
        }

        public void OnIdleUpdate(bool idle) => Calls.Add(idle ? "idle" : "active");
    }

    /// <summary>Convenience method so we don't have to go through the output ID dance when we only want an
    /// immediate output for a given output ID.</summary>
    private static IWatermarkOutput CreateImmediateOutput(WatermarkOutputMultiplexer multiplexer)
    {
        string id = Guid.NewGuid().ToString();
        multiplexer.RegisterNewOutput(id);
        return multiplexer.GetImmediateOutput(id);
    }

    /// <summary>Convenience method so we don't have to go through the output ID dance when we only want a
    /// deferred output for a given output ID.</summary>
    private static IWatermarkOutput CreateDeferredOutput(WatermarkOutputMultiplexer multiplexer)
    {
        string id = Guid.NewGuid().ToString();
        multiplexer.RegisterNewOutput(id);
        return multiplexer.GetDeferredOutput(id);
    }
}
