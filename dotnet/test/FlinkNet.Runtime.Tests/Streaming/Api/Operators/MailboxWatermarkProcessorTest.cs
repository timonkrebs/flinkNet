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

using FlinkNet.Runtime.Event;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Api.Watermarks;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.WatermarkStatuses;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;
using IMailOptions = FlinkNet.Api.Common.Operators.IMailboxExecutor.IMailOptions;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>Test for <see cref="MailboxWatermarkProcessor"/>.</summary>
public class MailboxWatermarkProcessorTest
{
    [Fact]
    public void TestEmitWatermarkInsideMailbox()
    {
        var output = new WatermarkOutput();
        var mailbox = new TestMailbox();
        var timerService = new NoOpInternalTimeServiceManager();
        var watermarkProcessor = new MailboxWatermarkProcessor(output, mailbox, timerService);

        watermarkProcessor.EmitWatermarkInsideMailbox(new Watermark(1));
        watermarkProcessor.EmitWatermarkInsideMailbox(new Watermark(2));
        watermarkProcessor.EmitWatermarkInsideMailbox(new Watermark(3));
        Assert.Equal([new Watermark(1), new Watermark(2), new Watermark(3)], output.Watermarks);

        mailbox.Execute(IMailOptions.Options(), () => { }, "checkpoint mail");

        watermarkProcessor.EmitWatermarkInsideMailbox(new Watermark(4));
        watermarkProcessor.EmitWatermarkInsideMailbox(new Watermark(5));
        Assert.Equal(3, output.Watermarks.Count);

        // The rest is only scheduled once, and it can be deferred.
        Assert.Equal(["checkpoint mail", "EmitWatermarkInsideMailbox"], mailbox.Descriptions);
        Assert.True(mailbox.TryYield());
        Assert.False(mailbox.TryYield());
        Assert.Equal(3, output.Watermarks.Count);

        mailbox.RunAll();
        Assert.Equal(
            [new Watermark(1), new Watermark(2), new Watermark(3), new Watermark(5)], output.Watermarks);
    }

    /// <summary>Not in Java: if the rest is interrupted again, it is scheduled once more.</summary>
    [Fact]
    public void TestSecondInterruption()
    {
        var output = new WatermarkOutput();
        var mailbox = new TestMailbox();
        var watermarkProcessor =
            new MailboxWatermarkProcessor(output, mailbox, new NoOpInternalTimeServiceManager());
        mailbox.Execute(IMailOptions.Options(), () => { }, "first mail");
        watermarkProcessor.EmitWatermarkInsideMailbox(new Watermark(1));
        mailbox.Execute(IMailOptions.Options(), () => { }, "second mail");

        // the rest runs before the second mail, which interrupts it
        Assert.True(mailbox.TryYield());
        mailbox.RunNext();
        Assert.Equal(["second mail", "EmitWatermarkInsideMailbox"], mailbox.Descriptions);
        Assert.Empty(output.Watermarks);

        mailbox.RunAll();
        Assert.Equal([new Watermark(1)], output.Watermarks);
    }

    /// <summary>Not in Java: a watermark that is late, for example because the inputs of an operator are
    /// combined again after a mail, doesn't move the time back.</summary>
    [Fact]
    public void TheWatermarkDoesNotDecrease()
    {
        var output = new WatermarkOutput();
        var watermarkProcessor =
            new MailboxWatermarkProcessor(output, new TestMailbox(), new NoOpInternalTimeServiceManager());

        watermarkProcessor.EmitWatermarkInsideMailbox(new Watermark(2));
        watermarkProcessor.EmitWatermarkInsideMailbox(new Watermark(1));

        Assert.Equal([new Watermark(2), new Watermark(2)], output.Watermarks);
    }

    private sealed class WatermarkOutput : IOutput
    {
        public List<Watermark> Watermarks { get; } = [];

        public void EmitWatermark(Watermark mark) => Watermarks.Add(mark);

        public void EmitWatermarkStatus(WatermarkStatus watermarkStatus) => throw new NotSupportedException();

        public void Collect<TSide>(OutputTag<TSide> outputTag, StreamRecord<TSide> record) =>
            throw new NotSupportedException();

        public void EmitLatencyMarker(LatencyMarker latencyMarker) => throw new NotSupportedException();

        public void EmitRecordAttributes(RecordAttributes recordAttributes) =>
            throw new NotSupportedException();

        public void EmitWatermark(WatermarkEvent watermark) => throw new NotSupportedException();
    }

    private sealed class NoOpInternalTimeServiceManager : IInternalTimeServiceManager
    {
        public void AdvanceWatermark(Watermark watermark) => throw new NotSupportedException();

        public bool TryAdvanceWatermark(Watermark watermark, Func<bool> shouldStopAdvancing) =>
            !shouldStopAdvancing();

        public void SnapshotToRawKeyedState(
            KeyedStateCheckpointOutputStream stateCheckpointOutputStream, string operatorName) =>
            throw new NotSupportedException();
    }
}
