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

using FlinkNet.Streaming.Runtime.Io.Checkpointing;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.Streaming.Runtime.Tasks;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Io.Checkpointing;

/// <summary><see cref="BarrierAlignmentUtil"/> test.</summary>
public class BarrierAlignmentUtilTest
{
    private static readonly TimeSpan Delay = TimeSpan.FromMinutes(10);

    private readonly MailboxProcessor _mailboxProcessor;
    private readonly TestProcessingTimeService _timerService = new();
    private readonly BarrierAlignmentUtil.DelayableTimer _delayableTimer;

    public BarrierAlignmentUtilTest()
    {
        _mailboxProcessor = new MailboxProcessor(_ => { });
        _timerService.SetCurrentTime(1000);
        _delayableTimer = BarrierAlignmentUtil.CreateRegisterTimerCallback(
            _mailboxProcessor.GetMainMailboxExecutor(), _timerService);
    }

    [Fact]
    public void TestDelayableTimerNotHiddenException()
    {
        // simulate Exception in checkpoint sync phase
        _delayableTimer(() => throw new InvalidDataException("expected"), Delay);

        _timerService.Advance((long)Delay.TotalMilliseconds);

        Assert.Throws<InvalidDataException>(() => _mailboxProcessor.RunMailboxStep());
    }

    // Not in Java.
    [Fact]
    public void TestDelayableTimerRunsInMailboxAfterDelay()
    {
        int numRuns = 0;
        _delayableTimer(() => numRuns++, Delay);

        _timerService.Advance((long)Delay.TotalMilliseconds - 1);
        Assert.False(_mailboxProcessor.HasMail());

        _timerService.Advance(1);
        Assert.Equal(0, numRuns);
        Assert.True(_mailboxProcessor.RunMailboxStep());
        Assert.Equal(1, numRuns);
    }

    // Not in Java.
    [Fact]
    public void TestDelayableTimerCanBeCancelled()
    {
        Action cancel = _delayableTimer(() => Assert.Fail("The timer was cancelled."), Delay);
        cancel();

        _timerService.Advance((long)Delay.TotalMilliseconds);
        Assert.False(_mailboxProcessor.HasMail());
    }
}
