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
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using FlinkNet.Tests.TestUtils;
using Xunit;
using static FlinkNet.Streaming.Runtime.Tasks.Mailbox.ITaskMailbox;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks.Mailbox;

/// <summary>Tests for <see cref="MailboxExecutorImpl"/>.</summary>
public class MailboxExecutorImplTest
{
    private const int DefaultPriority = 0;

    private readonly IMailboxExecutor _mailboxExecutor;

    private readonly TaskMailboxImpl _mailbox = new();

    private readonly MailboxProcessor _mailboxProcessor;

    public MailboxExecutorImplTest()
    {
        _mailboxExecutor = new MailboxExecutorImpl(_mailbox, DefaultPriority);
        _mailboxProcessor = new MailboxProcessor(_ => { }, _mailbox);
    }

    [Fact]
    public void TestIsIdle()
    {
        var processor = new MailboxProcessor(controller => controller.SuspendDefaultAction());
        var executor = (MailboxExecutorImpl)processor.GetMailboxExecutor(DefaultPriority);

        Assert.False(executor.IsIdle);

        processor.RunMailboxStep(); // let the default action suspend mailbox
        processor.AllActionsCompleted();
        // process AllActionsCompleted() mail or any other remaining control mails
        while (processor.RunMailboxStep())
        {
        }

        Assert.True(executor.IsIdle);

        executor.Execute(IMailboxExecutor.IMailOptions.Options(), () => { }, "");
        Assert.False(executor.IsIdle);

        processor.Mailbox.Drain();
        processor.Mailbox.Quiesce();
        Assert.False(executor.IsIdle);
    }

    [Fact]
    public void TestOperations()
    {
        bool wasExecuted = false;
        TestThread.Start(() => _mailboxExecutor.Execute(() => wasExecuted = true, "")).Sync();

        _mailbox.Take(DefaultPriority).Run();
        Assert.True(wasExecuted);
    }

    [Fact]
    public void TestDeferrable()
    {
        const int priority = 42;
        IMailboxExecutor localExecutor = _mailboxProcessor.GetMailboxExecutor(priority);
        bool deferrableMailExecuted = false;
        localExecutor.Execute(
            IMailboxExecutor.IMailOptions.Deferrable(),
            () => deferrableMailExecuted = true,
            "deferrable mail");
        Assert.False(localExecutor.TryYield());
        Assert.False(deferrableMailExecuted);
        Assert.False(_mailboxExecutor.TryYield());
        Assert.False(deferrableMailExecuted);
        Assert.True(_mailboxProcessor.RunMailboxStep());
        Assert.True(deferrableMailExecuted);
    }

    [Fact]
    public void TestClose()
    {
        var yieldRun = new TestRunnable();
        var leftoverRun = new TestRunnable();
        _mailboxExecutor.Execute(yieldRun.Run, "yieldRun");
        Task? leftoverFuture = null;
        TestThread.Start(() => leftoverFuture = _mailboxExecutor.Submit(leftoverRun.Run, "leftoverRun"))
            .Sync();

        Assert.True(_mailboxExecutor.TryYield());
        Assert.Same(Thread.CurrentThread, yieldRun.ExecutedByThread);
        Assert.False(leftoverFuture!.IsCompleted);

        _mailboxProcessor.Dispose();

        Assert.True(leftoverFuture.IsCanceled);
        Assert.Null(leftoverRun.ExecutedByThread);

        // yielding should not work after shutdown().
        Assert.Throws<MailboxClosedException>(() => _mailboxExecutor.TryYield());
        Assert.Throws<MailboxClosedException>(_mailboxExecutor.Yield);
    }

    [Fact]
    public void TestTryYield()
    {
        var testRunnable = new TestRunnable();
        TestThread.Start(() => _mailboxExecutor.Execute(testRunnable.Run, "testRunnable")).Sync();
        Assert.True(_mailboxExecutor.TryYield());
        Assert.False(_mailboxExecutor.TryYield());
        Assert.Same(Thread.CurrentThread, testRunnable.ExecutedByThread);
    }

    [Fact]
    public void TestYield()
    {
        var testRunnable = new TestRunnable();
        TestThread submitThread =
            TestThread.Start(() => _mailboxExecutor.Execute(testRunnable.Run, "testRunnable"));

        _mailboxExecutor.Yield();
        submitThread.Sync();

        Assert.Same(Thread.CurrentThread, testRunnable.ExecutedByThread);
    }

    /// <summary>Not in Java: the exception of a mail is passed on as it is. In Java, a checked exception is
    /// wrapped.</summary>
    [Fact]
    public void TestYieldToFailingMail()
    {
        var expected = new IOException("Expected");
        _mailboxExecutor.Execute(() => throw expected, "mail 1");
        _mailboxExecutor.Execute(() => throw expected, "mail 2");

        Assert.Same(expected, Assert.Throws<IOException>(_mailboxExecutor.Yield));
        Assert.Same(expected, Assert.Throws<IOException>(() => _mailboxExecutor.TryYield()));
        Assert.False(_mailboxExecutor.ShouldInterrupt());
    }

    /// <summary>Not in Java: a mail that is submitted only fails its own future.</summary>
    [Fact]
    public async Task TestSubmit()
    {
        var expected = new IOException("Expected");
        Task<int> successful = _mailboxExecutor.Submit(() => 42, "successful");
        Task failing = _mailboxExecutor.Submit(() => throw expected, "failing");
        Assert.True(_mailboxExecutor.ShouldInterrupt());

        _mailboxExecutor.Yield();
        _mailboxExecutor.Yield();

        Assert.False(_mailboxExecutor.ShouldInterrupt());
        Assert.Equal(42, await successful);
        Assert.Same(expected, await Assert.ThrowsAsync<IOException>(() => failing));
    }

    /// <summary>Not in Java: an executor only yields to mails with its own priority or a higher one. These
    /// are those of its operator and of the operators after it.</summary>
    [Fact]
    public void TestYieldOnlyToDownstreamOperators()
    {
        var executed = new List<int>();
        foreach (int priority in new[] { 1, 0, 2, 1 })
        {
            _mailboxProcessor.GetMailboxExecutor(priority).Execute(() => executed.Add(priority), "mail");
        }

        IMailboxExecutor executor = _mailboxProcessor.GetMailboxExecutor(1);
        while (executor.TryYield())
        {
        }

        Assert.Equal([1, 2, 1], executed);
        Assert.True(_mailboxExecutor.TryYield());
        Assert.Equal([1, 2, 1, 0], executed);
        Assert.Equal(1, ((MailboxExecutorImpl)executor).Priority);
    }

    /// <summary>Test action that tracks execution.</summary>
    private sealed class TestRunnable
    {
        public Thread? ExecutedByThread { get; private set; }

        public void Run()
        {
            Assert.Null(ExecutedByThread);
            ExecutedByThread = Thread.CurrentThread;
        }
    }
}
