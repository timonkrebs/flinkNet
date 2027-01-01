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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Metrics;
using FlinkNet.Runtime.Metrics;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.TestUtils;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks.Mailbox;

/// <summary>Unit tests for <see cref="MailboxProcessor"/>.</summary>
public class TaskMailboxProcessorTest
{
    private const int DefaultPriority = 0;

    [Fact]
    public void TestRejectIfNotOpen()
    {
        var mailboxProcessor = new MailboxProcessor(_ => { });
        mailboxProcessor.PrepareClose();
        // Should not be able to accept actions if not opened.
        Assert.Throws<ITaskMailbox.MailboxClosedException>(
            () => mailboxProcessor.GetMailboxExecutor(DefaultPriority).Execute(() => { }, "dummy"));
    }

    [Fact]
    public void TestSubmittingRunnableWithException()
    {
        using var mailboxProcessor = new MailboxProcessor(_ => { });
        TestThread submitThread = TestThread.Start(() => mailboxProcessor.GetMainMailboxExecutor().Execute(
            () => throw new FlinkException("Expected"), "testSubmittingRunnableWithException"));

        Assert.Equal("Expected", Assert.Throws<FlinkException>(mailboxProcessor.RunMailboxLoop).Message);

        submitThread.Sync();
    }

    [Fact]
    public void TestShutdown()
    {
        var mailboxProcessor = new MailboxProcessor(_ => { });
        Task testRunnableFuture =
            mailboxProcessor.GetMailboxExecutor(DefaultPriority).Submit(() => { }, "testRunnableFuture");
        mailboxProcessor.PrepareClose();

        // Should not be able to accept actions if not opened.
        Assert.Throws<ITaskMailbox.MailboxClosedException>(
            () => mailboxProcessor.GetMailboxExecutor(DefaultPriority).Execute(() => { }, "dummy"));

        Assert.False(testRunnableFuture.IsCompleted);

        mailboxProcessor.Dispose();
        Assert.True(testRunnableFuture.IsCanceled);
    }

    [Fact]
    public void TestRunDefaultActionAndMails()
    {
        bool stop = false;
        int counter = 0;
        var mailboxThread = new MailboxThread(controller =>
        {
            counter++;
            if (stop)
            {
                controller.AllActionsCompleted();
            }
            else
            {
                Thread.Sleep(10);
            }
        });

        MailboxProcessor mailboxProcessor = mailboxThread.StartLoop();
        mailboxProcessor.GetMailboxExecutor(DefaultPriority).Execute(() => stop = true, "stop");
        mailboxThread.Join();
        Assert.True(counter > 0);
        Assert.True(mailboxProcessor.MailboxMetricsControl.MailCounter.Count > 0);
    }

    [Fact]
    public void TestRunDefaultAction()
    {
        const int expectedInvocations = 3;
        int counter = 0;
        var mailboxThread = new MailboxThread(controller =>
        {
            if (++counter == expectedInvocations)
            {
                controller.AllActionsCompleted();
            }
        });

        mailboxThread.StartLoop();
        mailboxThread.Join();
        Assert.Equal(expectedInvocations, counter);
    }

    [Fact]
    public void TestSignalUnAvailable()
    {
        int counter = 0;
        MailboxDefaultAction.ISuspension? suspendedAction = null;
        using var actionSuspendedLatch = new ManualResetEventSlim();
        const int blockAfterInvocations = 3;
        const int totalInvocations = blockAfterInvocations * 2;

        var mailboxThread = new MailboxThread(controller =>
        {
            if (++counter == blockAfterInvocations)
            {
                suspendedAction = controller.SuspendDefaultAction();
                actionSuspendedLatch.Set();
            }
            else if (counter == totalInvocations)
            {
                controller.AllActionsCompleted();
            }
        });

        MailboxProcessor mailboxProcessor = mailboxThread.StartLoop();
        actionSuspendedLatch.Wait();
        Assert.Equal(blockAfterInvocations, Volatile.Read(ref counter));

        mailboxProcessor.GetMailboxExecutor(DefaultPriority).Execute(suspendedAction!.Resume, "resume");
        mailboxThread.Join();
        Assert.Equal(totalInvocations, counter);
    }

    [Fact]
    public void TestSignalUnAvailablePingPong()
    {
        MailboxDefaultAction.ISuspension? suspendedAction = null;
        const int totalSwitches = 10000;
        int count = 0;
        var mailboxThread = new MailboxThread(controller =>
        {
            // If this is violated, it means that the default action was invoked while we assumed suspension
            Assert.Null(Interlocked.CompareExchange(
                ref suspendedAction, controller.SuspendDefaultAction(), null));

            ++count;

            if (count == totalSwitches)
            {
                controller.AllActionsCompleted();
            }
            else if (count % 1000 == 0)
            {
                Thread.Sleep(1);
            }
        });

        MailboxProcessor mailboxProcessor = mailboxThread.StartLoop();
        bool isFinished = false;
        TestThread asyncUnblocker = TestThread.Start(() =>
        {
            int count = 0;
            while (!Volatile.Read(ref isFinished))
            {
                IMailboxExecutor executor = mailboxProcessor.GetMailboxExecutor(DefaultPriority);
                if (Interlocked.Exchange(ref suspendedAction, null) is { } suspension)
                {
                    executor.Execute(suspension.Resume, "resume");
                }
                else
                {
                    executor.Execute(() => { }, "dummy");
                }

                if (++count % 5000 == 0)
                {
                    Thread.Sleep(1);
                }
            }
        });

        mailboxThread.Join();
        Volatile.Write(ref isFinished, true);
        asyncUnblocker.Sync();
        Assert.Equal(totalSwitches, count);
    }

    /// <summary>Testing that canceling after closing will not lead to an exception.</summary>
    [Fact]
    public void TestCancelAfterClose()
    {
        var mailboxProcessor = new MailboxProcessor(_ => { });
        mailboxProcessor.Dispose();
        mailboxProcessor.AllActionsCompleted();
    }

    /// <summary>FLINK-14304: Avoid newly spawned letters to prevent input processing from ever
    /// happening.</summary>
    [Fact]
    public void TestAvoidStarvation()
    {
        const int expectedInvocations = 3;
        int counter = 0;
        int index = 0;
        var mailboxThread = new MailboxThread(controller =>
        {
            if (++counter == expectedInvocations)
            {
                controller.AllActionsCompleted();
            }
        });

        mailboxThread.StartLoop(mailboxProcessor =>
        {
            IMailboxExecutor mailboxExecutor = mailboxProcessor.GetMailboxExecutor(DefaultPriority);
            mailboxExecutor.Execute(Run, "Blocking mail {0}", index);

            void Run() => mailboxExecutor.Execute(Run, "Blocking mail {0}", ++index);
        });
        mailboxThread.Join();

        Assert.Equal(expectedInvocations, counter);
        Assert.Equal(expectedInvocations, index);
    }

    [Fact]
    public void TestSuspendRunningMailboxLoop()
    {
        // given: Thread for suspending the suspendable loop.
        using var doSomeWork = new ManualResetEventSlim();
        bool stop = false;
        var mailboxProcessor = new MailboxProcessor(controller =>
        {
            doSomeWork.Set();
            if (stop)
            {
                controller.AllActionsCompleted();
            }
        });

        TestThread suspendThread = TestThread.Start(() =>
        {
            // Ensure that loop was started.
            doSomeWork.Wait();

            // when: Suspend the suspendable loop.
            mailboxProcessor.Suspend();

            // and: Execute the command for stopping the loop.
            mailboxProcessor.GetMailboxExecutor(DefaultPriority).Execute(() => stop = true, "stop");
        });

        // when: Start the suspendable loop.
        mailboxProcessor.RunMailboxLoop();

        suspendThread.Sync();

        // then: Mailbox is not stopped because it was suspended before the stop command.
        Assert.False(stop);

        // when: Resume the suspendable loop.
        mailboxProcessor.RunMailboxLoop();

        // then: Stop command successfully executed because it was in the queue.
        Assert.False(mailboxProcessor.IsMailboxLoopRunning);
        Assert.True(stop);
    }

    [Fact]
    public void TestResumeMailboxLoopAfterAllActionsCompleted()
    {
        // given: Configured suspendable loop.
        bool start = false;
        var mailboxProcessor = new MailboxProcessor(_ => start = true);

        // when: Complete mailbox loop immediately after start.
        mailboxProcessor.AllActionsCompleted();
        mailboxProcessor.RunMailboxLoop();

        // then: Mailbox is finished without execution any job.
        Assert.False(mailboxProcessor.IsMailboxLoopRunning);
        Assert.False(start);

        // when: Start the suspendable loop again.
        mailboxProcessor.RunMailboxLoop();

        // then: Nothing happens because mailbox is already permanently finished.
        Assert.False(start);
    }

    [Fact]
    public void TestResumeMailboxLoop()
    {
        // given: Configured suspendable loop.
        bool start = false;
        var mailboxProcessor = new MailboxProcessor(controller =>
        {
            start = true;
            controller.AllActionsCompleted();
        });

        // when: Suspend mailbox loop immediately after start.
        mailboxProcessor.Suspend();
        mailboxProcessor.RunMailboxLoop();

        // then: Mailbox is not finished but job didn't execute because it was suspended.
        Assert.False(start);

        // when: Start the suspendable loop again.
        mailboxProcessor.RunMailboxLoop();

        // then: Job is done.
        Assert.True(start);
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    /// <summary>Not in Java: an exception that another thread has reported is thrown before other mails are
    /// executed, and keeps its stack trace.</summary>
    [Fact]
    public void TestReportThrowable()
    {
        using var mailboxProcessor = new MailboxProcessor(_ => { });
        bool isExecuted = false;
        mailboxProcessor.GetMainMailboxExecutor().Execute(() => isExecuted = true, "mail");
        var expected = Record.Exception(ThrowInOtherMethod);
        TestThread.Start(() => mailboxProcessor.ReportThrowable(expected!)).Sync();

        var actual = Assert.Throws<IOException>(mailboxProcessor.RunMailboxLoop);

        Assert.Same(expected, actual);
        Assert.Contains(nameof(ThrowInOtherMethod), actual.StackTrace);
        Assert.False(isExecuted);

        static void ThrowInOtherMethod() => throw new IOException("Expected");
    }

    /// <summary>Not in Java: the time in which mails are executed does not count as idle.</summary>
    [Fact]
    public void TestSuspensionTimer()
    {
        var timer = new RecordingTimer();
        MailboxDefaultAction.ISuspension? suspension = null;
        var mailboxProcessor = new MailboxProcessor(controller =>
        {
            timer.MarkStart();
            suspension = controller.SuspendDefaultAction(timer);
        });
        IMailboxExecutor executor = mailboxProcessor.GetMainMailboxExecutor();

        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.False(mailboxProcessor.IsDefaultActionAvailable);
        Assert.False(mailboxProcessor.RunMailboxStep());

        executor.Execute(() => timer.Events.Add("mail 1"), "mail 1");
        executor.Execute(() => timer.Events.Add("mail 2"), "mail 2");
        executor.Execute(suspension!.Resume, "resume");
        executor.Execute(mailboxProcessor.AllActionsCompleted, "end");
        mailboxProcessor.RunMailboxLoop();

        Assert.Equal(["start", "end", "mail 1", "mail 2"], timer.Events);
        Assert.True(mailboxProcessor.IsDefaultActionAvailable);
        Assert.Equal(5, mailboxProcessor.MailboxMetricsControl.MailCounter.Count);
    }

    /// <summary>Not in Java: after each mail, the task is idle again. A single step only executes one
    /// mail.</summary>
    [Fact]
    public void TestSuspensionTimerGoesOnAfterMail()
    {
        var timer = new RecordingTimer();
        var mailboxProcessor = new MailboxProcessor(controller =>
        {
            timer.MarkStart();
            controller.SuspendDefaultAction(timer);
        });
        IMailboxExecutor executor = mailboxProcessor.GetMainMailboxExecutor();
        Assert.True(mailboxProcessor.RunMailboxStep());

        executor.Execute(() => timer.Events.Add("mail 1"), "mail 1");
        executor.Execute(() => timer.Events.Add("mail 2"), "mail 2");
        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.Equal(["start", "end", "mail 1", "start"], timer.Events);
        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.False(mailboxProcessor.RunMailboxStep());
        Assert.Equal(["start", "end", "mail 1", "start", "end", "mail 2", "start"], timer.Events);

        // mail 4 is not there yet when the loop takes all mails
        timer.Events.Clear();
        executor.Execute(
            () =>
            {
                timer.Events.Add("mail 3");
                executor.Execute(() => timer.Events.Add("mail 4"), "mail 4");
                executor.Execute(mailboxProcessor.AllActionsCompleted, "end");
            },
            "mail 3");
        mailboxProcessor.RunMailboxLoop();
        Assert.Equal(["end", "mail 3", "start", "end", "mail 4", "start"], timer.Events.Take(6));
        Assert.Equal("start", timer.Events[^1]);
    }

    /// <summary>Not in Java: a single step after <see cref="MailboxProcessor.Suspend"/> resumes the
    /// mailbox.</summary>
    [Fact]
    public void TestSingleStepAfterSuspend()
    {
        int actions = 0;
        var mailboxProcessor = new MailboxProcessor(_ => actions++);

        mailboxProcessor.Suspend();
        Assert.True(mailboxProcessor.RunSingleMailboxLoop());
        Assert.Equal(0, actions);
        Assert.True(mailboxProcessor.RunSingleMailboxLoop());
        Assert.Equal(1, actions);

        mailboxProcessor.Suspend();
        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.Equal(1, actions);
        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.Equal(2, actions);
    }

    /// <summary>Not in Java: a suspension can be resumed from any thread, also twice or if the mailbox is
    /// closed, and the default action can only be suspended once.</summary>
    [Fact]
    public void TestSuspendAndResume()
    {
        var suspensions = new List<MailboxDefaultAction.ISuspension>();
        MailboxDefaultAction.IController? lastController = null;
        var mailboxProcessor = new MailboxProcessor(controller =>
        {
            lastController = controller;
            suspensions.Add(controller.SuspendDefaultAction());
        });

        Assert.True(mailboxProcessor.RunSingleMailboxLoop());
        Assert.Throws<InvalidOperationException>(() => lastController!.SuspendDefaultAction());

        TestThread.Start(suspensions[0].Resume).Sync();
        Assert.False(mailboxProcessor.IsDefaultActionAvailable);
        Assert.True(mailboxProcessor.RunSingleMailboxLoop());
        Assert.Equal(2, suspensions.Count);

        // this suspension has already ended
        suspensions[0].Resume();
        Assert.False(mailboxProcessor.IsDefaultActionAvailable);
        Assert.False(mailboxProcessor.RunSingleMailboxLoop());
        suspensions[1].Resume();
        Assert.True(mailboxProcessor.IsDefaultActionAvailable);

        TestThread.Start(() => Assert.Throws<InvalidOperationException>(
            () => lastController!.SuspendDefaultAction())).Sync();
        TestThread.Start(() => Assert.Throws<InvalidOperationException>(
            mailboxProcessor.RunMailboxLoop)).Sync();
        mailboxProcessor.Dispose();
        TestThread.Start(suspensions[1].Resume).Sync();
    }

    [Fact]
    public void TestDrain()
    {
        var mailboxProcessor = new MailboxProcessor(_ => { });
        var executed = new List<int>();
        IMailboxExecutor executor = mailboxProcessor.GetMainMailboxExecutor();
        executor.Execute(() => executed.Add(1), "mail 1");
        executor.Execute(() => executed.Add(2), "mail 2");
        mailboxProcessor.PrepareClose();

        mailboxProcessor.Drain();

        Assert.Equal([1, 2], executed);
        Assert.False(mailboxProcessor.HasMail());
    }

    /// <summary>Not in Java: how the time that a mail waits in the mailbox is measured.</summary>
    [Fact]
    public void TestLatencyMeasurement()
    {
        var timerService = new TestProcessingTimeService();
        var latencies = new DescriptiveStatisticsHistogram(10);
        var control = new MailboxMetricsController(latencies, new SimpleCounter());
        var mailboxProcessor = new MailboxProcessor(_ => { }, new TaskMailboxImpl(), control);
        IMailboxExecutor executor = mailboxProcessor.GetMainMailboxExecutor();
        Assert.Throws<InvalidOperationException>(control.StartLatencyMeasurement);
        control.SetupLatencyMeasurement(timerService, executor);
        Assert.Throws<InvalidOperationException>(
            () => control.SetupLatencyMeasurement(timerService, executor));

        // the first mail that is not a poison mail starts the measurement
        mailboxProcessor.Suspend();
        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.False(control.IsLatencyMeasurementStarted);
        executor.Execute(() => { }, "mail");
        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.True(control.IsLatencyMeasurementStarted);
        Assert.Throws<InvalidOperationException>(control.StartLatencyMeasurement);

        control.SetLatencyMeasurementInterval(10);
        timerService.Advance(MailboxMetricsController.DefaultLatencyMeasurementInterval - 1);
        Assert.False(mailboxProcessor.HasMail());
        timerService.Advance(1);
        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.Equal(1, latencies.Count);

        timerService.Advance(10);
        Thread.Sleep(20);
        Assert.True(mailboxProcessor.RunMailboxStep());
        Assert.Equal(2, latencies.Count);
        Assert.True(latencies.GetStatistics().Max >= 19);
        Assert.Equal(4, control.MailCounter.Count);
    }

    private sealed class RecordingTimer : IPeriodTimer
    {
        public List<string> Events { get; } = [];

        public void MarkStart() => Events.Add("start");

        public void MarkEnd() => Events.Add("end");
    }

    /// <summary>A thread with a mailbox.</summary>
    private sealed class MailboxThread(Action<MailboxDefaultAction.IController> defaultAction)
    {
        private TestThread? _thread;

        /// <summary>Starts the thread, which runs the loop of its mailbox.</summary>
        /// <param name="beforeLoop">Is called before the loop starts.</param>
        public MailboxProcessor StartLoop(Action<MailboxProcessor>? beforeLoop = null)
        {
            MailboxProcessor? mailboxProcessor = null;
            using var isCreated = new ManualResetEventSlim();
            using var canRun = new ManualResetEventSlim();
            using var isRunning = new ManualResetEventSlim();
            _thread = TestThread.Start(() =>
            {
                mailboxProcessor = new MailboxProcessor(defaultAction);
                isCreated.Set();
                canRun.Wait();
                isRunning.Set();
                mailboxProcessor.RunMailboxLoop();
            });
            isCreated.Wait();
            beforeLoop?.Invoke(mailboxProcessor!);
            canRun.Set();
            isRunning.Wait();
            return mailboxProcessor!;
        }

        /// <summary>Waits for the end of the loop.</summary>
        public void Join() => _thread!.Sync();
    }
}
