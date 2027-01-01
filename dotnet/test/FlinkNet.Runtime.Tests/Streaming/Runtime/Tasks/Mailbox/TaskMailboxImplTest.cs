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

/// <summary>Unit tests for <see cref="TaskMailboxImpl"/>.</summary>
public sealed class TaskMailboxImplTest : IDisposable
{
    private const int DefaultPriority = 0;

    private static readonly Action NoOp = () => { };

    /// <summary>Object under test.</summary>
    private ITaskMailbox _taskMailbox = new TaskMailboxImpl();

    private readonly Thread _thread = Thread.CurrentThread;

    public void Dispose()
    {
        if (Thread.CurrentThread == _thread)
        {
            _taskMailbox.Close();
        }
    }

    [Fact]
    public void TestContracts()
    {
        var testObjects = new Queue<Mail>();
        Assert.False(_taskMailbox.HasMail());

        for (int i = 0; i < 10; ++i)
        {
            var mail = new Mail(NoOp, DefaultPriority, "mail, DEFAULT_PRIORITY");
            testObjects.Enqueue(mail);
            _taskMailbox.Put(mail);
            Assert.True(_taskMailbox.HasMail());
        }

        while (testObjects.Count > 0)
        {
            Assert.Same(testObjects.Dequeue(), _taskMailbox.Take(DefaultPriority));
            Assert.Equal(testObjects.Count > 0, _taskMailbox.HasMail());
        }
    }

    /// <summary>Test the producer-consumer pattern using the blocking methods on the mailbox.</summary>
    [Fact]
    public void TestConcurrentPutTakeBlocking() => TestPutTake(mailbox => mailbox.Take(DefaultPriority));

    /// <summary>Test the producer-consumer pattern using the non-blocking methods and waits on the
    /// mailbox.</summary>
    [Fact]
    public void TestConcurrentPutTakeNonBlockingAndWait() => TestPutTake(mailbox =>
    {
        Mail? mail;
        while ((mail = mailbox.TryTake(DefaultPriority)) is null)
        {
        }
        return mail;
    });

    /// <summary>Test that closing the mailbox unblocks pending accesses with correct exceptions.</summary>
    [Fact]
    public void TestCloseUnblocks() => TestAllPuttingUnblocksInternal(mailbox => mailbox.Close());

    /// <summary>Test that silencing the mailbox unblocks pending accesses with correct exceptions.</summary>
    [Fact]
    public void TestQuiesceUnblocks() => TestAllPuttingUnblocksInternal(mailbox => mailbox.Quiesce());

    [Fact]
    public void TestLifeCycleQuiesce()
    {
        _taskMailbox.Put(new Mail(NoOp, DefaultPriority, "NO_OP, DEFAULT_PRIORITY"));
        _taskMailbox.Put(new Mail(NoOp, DefaultPriority, "NO_OP, DEFAULT_PRIORITY"));
        _taskMailbox.Quiesce();
        TestLifecyclePuttingInternal();
        _taskMailbox.Take(DefaultPriority);
        Assert.NotNull(_taskMailbox.TryTake(DefaultPriority));
        Assert.Null(_taskMailbox.TryTake(DefaultPriority));
    }

    [Fact]
    public void TestLifeCycleClose()
    {
        _taskMailbox.Close();
        TestLifecyclePuttingInternal();

        Assert.Throws<MailboxClosedException>(() => _taskMailbox.Take(DefaultPriority));
        Assert.Throws<MailboxClosedException>(() => _taskMailbox.TryTake(DefaultPriority));
    }

    private void TestLifecyclePuttingInternal()
    {
        Assert.Throws<MailboxClosedException>(
            () => _taskMailbox.Put(new Mail(NoOp, DefaultPriority, "NO_OP, DEFAULT_PRIORITY")));
        Assert.Throws<MailboxClosedException>(
            () => _taskMailbox.Put(new Mail(Urgent(), NoOp, MaxPriority, "NO_OP")));
    }

    private void TestAllPuttingUnblocksInternal(Action<ITaskMailbox> unblockMethod)
    {
        TestUnblocksInternal(
            () => _taskMailbox.Put(new Mail(NoOp, DefaultPriority, "NO_OP, DEFAULT_PRIORITY")),
            unblockMethod);
        _taskMailbox = new TaskMailboxImpl();
        TestUnblocksInternal(
            () => _taskMailbox.Put(new Mail(Urgent(), NoOp, MaxPriority, "NO_OP")), unblockMethod);
    }

    private void TestUnblocksInternal(Action testMethod, Action<ITaskMailbox> unblockMethod)
    {
        var blockedThreads = new TestThread[8];
        using var countDownLatch = new CountdownEvent(blockedThreads.Length);
        for (int i = 0; i < blockedThreads.Length; ++i)
        {
            blockedThreads[i] = TestThread.Start(() =>
            {
                countDownLatch.Signal();
                while (true)
                {
                    testMethod();
                }
            });
        }

        countDownLatch.Wait();
        unblockMethod(_taskMailbox);

        foreach (TestThread blockedThread in blockedThreads)
        {
            Assert.Throws<MailboxClosedException>(blockedThread.Sync);
        }
    }

    /// <summary>Test producer-consumer pattern through the mailbox in a concurrent setting (n-writer /
    /// 1-reader).</summary>
    private void TestPutTake(Func<ITaskMailbox, Mail> takeMethod)
    {
        const int numThreads = 10;
        const int numMailsPerThread = 1000;
        int[] results = new int[numThreads];
        var writerThreads = new TestThread[numThreads];

        for (int i = 0; i < writerThreads.Length; ++i)
        {
            int threadId = i;
            writerThreads[i] = TestThread.Start(() =>
            {
                for (int k = 0; k < numMailsPerThread; ++k)
                {
                    _taskMailbox.Put(new Mail(() => ++results[threadId], DefaultPriority, "result " + k));
                }
            });
        }

        // PORT NOTE: Java takes the mails after all of them have been put
        for (int i = 0; i < numThreads * numMailsPerThread / 2; i++)
        {
            takeMethod(_taskMailbox).Run();
        }
        foreach (TestThread writerThread in writerThreads)
        {
            writerThread.Sync();
        }

        bool isRunning = true;
        _taskMailbox.Put(new Mail(() => isRunning = false, DefaultPriority, "POISON_MAIL, DEFAULT_PRIORITY"));

        while (isRunning)
        {
            takeMethod(_taskMailbox).Run();
        }
        Assert.All(results, perThreadResult => Assert.Equal(numMailsPerThread, perThreadResult));
    }

    [Fact]
    public void TestPutAsHeadWithPriority()
    {
        var mailA = new Mail(Urgent(), NoOp, 2, "mailA");
        var mailB = new Mail(NoOp, 2, "mailB");
        var mailC = new Mail(NoOp, 1, "mailC");
        var mailD = new Mail(NoOp, 1, "mailD");

        _taskMailbox.Put(mailC);
        _taskMailbox.Put(mailB);
        _taskMailbox.Put(mailD);
        _taskMailbox.Put(mailA);

        Assert.Same(mailA, _taskMailbox.Take(2));
        Assert.Same(mailB, _taskMailbox.Take(2));
        Assert.Null(_taskMailbox.TryTake(2));

        Assert.Same(mailC, _taskMailbox.Take(1));
        Assert.Same(mailD, _taskMailbox.Take(1));

        Assert.Null(_taskMailbox.TryTake(1));
    }

    [Fact]
    public void TestPutWithPriorityAndReadingFromMainMailbox()
    {
        var mailA = new Mail(Urgent(), NoOp, 2, "mailA");
        var mailB = new Mail(NoOp, 2, "mailB");
        var mailC = new Mail(NoOp, 1, "mailC");
        var mailD = new Mail(NoOp, 1, "mailD");

        _taskMailbox.Put(mailC);
        _taskMailbox.Put(mailB);
        _taskMailbox.Put(mailD);
        _taskMailbox.Put(mailA);

        // same order for non-priority and priority on top
        Assert.Same(mailA, _taskMailbox.Take(DefaultPriority));
        Assert.Same(mailC, _taskMailbox.Take(DefaultPriority));
        Assert.Same(mailB, _taskMailbox.Take(DefaultPriority));
        Assert.Same(mailD, _taskMailbox.Take(DefaultPriority));
    }

    /// <summary>
    /// Tests the interaction of batch and non-batch methods.
    ///
    /// <para>Both <see cref="ITaskMailbox.Take"/> and <see cref="ITaskMailbox.TryTake"/> consume the batch
    /// but once drained will fetch elements from the remaining mails.</para>
    ///
    /// <para>In contrast, <see cref="ITaskMailbox.TryTakeFromBatch"/> will not return any mail once the batch
    /// is drained.</para>
    /// </summary>
    [Fact]
    public void TestBatchAndNonBatchTake()
    {
        Mail[] mails = Enumerable.Range(0, 6).Select(i => new Mail(NoOp, DefaultPriority, $"{i}")).ToArray();

        // create a batch with 3 mails
        Array.ForEach(mails[..3], _taskMailbox.Put);
        Assert.True(_taskMailbox.CreateBatch());
        // add 3 more mails after the batch
        Array.ForEach(mails[3..], _taskMailbox.Put);

        // now take all mails in the batch with all available methods
        Assert.Same(mails[0], _taskMailbox.TryTakeFromBatch());
        Assert.Same(mails[1], _taskMailbox.TryTake(DefaultPriority));
        Assert.Same(mails[2], _taskMailbox.Take(DefaultPriority));

        // batch empty, so only regular methods work
        Assert.Null(_taskMailbox.TryTakeFromBatch());
        Assert.Same(mails[3], _taskMailbox.TryTake(DefaultPriority));
        Assert.Same(mails[4], _taskMailbox.Take(DefaultPriority));

        // one unprocessed mail left
        Assert.Equal([mails[5]], _taskMailbox.Close());
    }

    [Fact]
    public void TestBatchDrain()
    {
        var mailA = new Mail(NoOp, MaxPriority, "mailA");
        var mailB = new Mail(NoOp, MaxPriority, "mailB");

        _taskMailbox.Put(mailA);
        Assert.True(_taskMailbox.CreateBatch());
        _taskMailbox.Put(mailB);
        Assert.Equal(2, _taskMailbox.Size);

        Assert.Equal([mailA, mailB], _taskMailbox.Drain());
        Assert.Equal(0, _taskMailbox.Size);
        Assert.False(_taskMailbox.HasMail());
        Assert.False(_taskMailbox.CreateBatch());
    }

    /// <summary>Not in Java: an urgent mail that could go to the batch directly is rejected as well if the
    /// mailbox doesn't accept mails any more.</summary>
    [Fact]
    public void TestRejectsUrgentMailAfterQuiesce()
    {
        _taskMailbox.Put(new Mail(NoOp, DefaultPriority, "mail"));
        Assert.True(_taskMailbox.CreateBatch());
        _taskMailbox.Quiesce();

        Assert.Throws<MailboxClosedException>(() => _taskMailbox.Put(
            new Mail(Urgent(), NoOp, DefaultPriority, "urgent mail")));
        Assert.Equal(1, _taskMailbox.Size);
    }

    [Fact]
    public void TestBatchPriority()
    {
        var mailA = new Mail(NoOp, 1, "mailA");
        var mailB = new Mail(NoOp, 2, "mailB");

        _taskMailbox.Put(mailA);
        Assert.True(_taskMailbox.CreateBatch());
        _taskMailbox.Put(mailB);

        Assert.Same(mailB, _taskMailbox.Take(2));
        Assert.Same(mailA, _taskMailbox.TryTakeFromBatch());
    }

    /// <summary>Testing that we cannot close while running exclusively.</summary>
    [Fact]
    public void TestRunExclusively()
    {
        using var exclusiveCodeStarted = new ManualResetEventSlim();
        const int numMails = 10;

        // send 10 mails in an atomic operation
        TestThread thread = TestThread.Start(() => _taskMailbox.RunExclusively(() =>
        {
            exclusiveCodeStarted.Set();
            for (int index = 0; index < numMails; index++)
            {
                _taskMailbox.Put(new Mail(NoOp, 1, "mailD"));
                Thread.Sleep(1);
            }
        }));

        exclusiveCodeStarted.Wait();
        // make sure that all 10 messages have been actually enqueued.
        Assert.Equal(numMails, _taskMailbox.Close().Count);
        thread.Sync();
    }

    /// <summary>We expect the urgent mail can be taken immediately during taking mail from batch
    /// queue.</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestPutHighPriorityMailDuringTakingFromBatch(bool isAsyncPut)
    {
        var mailA = new Mail(NoOp, DefaultPriority, "mailA");
        var mailB = new Mail(NoOp, DefaultPriority, "mailB");
        var mailC = new Mail(Urgent(), NoOp, DefaultPriority, "mailC");

        _taskMailbox.Put(mailA);
        _taskMailbox.Put(mailB);

        Assert.True(_taskMailbox.CreateBatch());
        Assert.Same(mailA, _taskMailbox.TryTakeFromBatch());

        PutMail(mailC, isAsyncPut);
        Assert.Same(mailC, _taskMailbox.TryTakeFromBatch());
        Assert.Same(mailB, _taskMailbox.TryTakeFromBatch());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestMailOrderWithBatch(bool isAsyncPut)
    {
        var mailA = new Mail(Urgent(), NoOp, DefaultPriority, "mailA");
        var mailB = new Mail(Urgent(), NoOp, DefaultPriority, "mailB");
        var mailC = new Mail(Urgent(), NoOp, DefaultPriority, "mailC");
        var mailD = new Mail(Urgent(), NoOp, DefaultPriority, "mailD");
        var mailE = new Mail(Urgent(), NoOp, DefaultPriority, "mailE");
        var mailF = new Mail(Urgent(), NoOp, DefaultPriority, "mailF");
        var mailG = new Mail(Urgent(), NoOp, DefaultPriority, "mailG");
        var mail1 = new Mail(NoOp, DefaultPriority, "mail1");
        var mail2 = new Mail(NoOp, DefaultPriority, "mail2");
        var mail3 = new Mail(NoOp, DefaultPriority, "mail3");
        var mail4 = new Mail(NoOp, DefaultPriority, "mail4");
        var mail5 = new Mail(NoOp, DefaultPriority, "mail5");
        var mail6 = new Mail(NoOp, DefaultPriority, "mail6");
        var mail7 = new Mail(NoOp, DefaultPriority, "mail7");

        PutMail(mail1, isAsyncPut);
        PutMail(mail2, isAsyncPut);
        PutMail(mail3, isAsyncPut);
        PutMail(mail4, isAsyncPut);
        Assert.True(_taskMailbox.CreateBatch());
        Assert.Same(mail1, _taskMailbox.TryTakeFromBatch());

        PutMail(mailA, isAsyncPut);
        PutMail(mailB, isAsyncPut);
        PutMail(mailC, isAsyncPut);

        // All urgent mails should be taken first, including all types of take methods
        Assert.Same(mailA, _taskMailbox.TryTakeFromBatch());
        Assert.Same(mailB, _taskMailbox.TryTake(DefaultPriority));
        Assert.Same(mailC, _taskMailbox.Take(DefaultPriority));
        Assert.Same(mail2, _taskMailbox.TryTakeFromBatch());

        PutMail(mail5, isAsyncPut);
        PutMail(mail6, isAsyncPut);
        PutMail(mail7, isAsyncPut);
        Assert.Same(mail3, _taskMailbox.TryTakeFromBatch());

        PutMail(mailD, isAsyncPut);
        PutMail(mailE, isAsyncPut);
        Assert.True(_taskMailbox.CreateBatch());
        PutMail(mailF, isAsyncPut);
        PutMail(mailG, isAsyncPut);

        // All urgent mails should be taken first, including all types of take methods
        Assert.Same(mailD, _taskMailbox.TryTakeFromBatch());
        Assert.Same(mailE, _taskMailbox.TryTake(DefaultPriority));
        Assert.Same(mailF, _taskMailbox.Take(DefaultPriority));
        Assert.Same(mailG, _taskMailbox.TryTakeFromBatch());

        Assert.Same(mail4, _taskMailbox.TryTakeFromBatch());
        Assert.Same(mail5, _taskMailbox.TryTake(DefaultPriority));
        Assert.Same(mail6, _taskMailbox.Take(DefaultPriority));
        Assert.Same(mail7, _taskMailbox.TryTake(DefaultPriority));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void TestOnlyOneUrgentMailAtTheSameTime(bool isAsyncPut)
    {
        var mailA = new Mail(Urgent(), NoOp, DefaultPriority, "mailA");
        var mailB = new Mail(Urgent(), NoOp, DefaultPriority, "mailB");
        var mailC = new Mail(Urgent(), NoOp, DefaultPriority, "mailC");
        var mail1 = new Mail(NoOp, DefaultPriority, "mail1");
        var mail2 = new Mail(NoOp, DefaultPriority, "mail2");
        var mail3 = new Mail(NoOp, DefaultPriority, "mail3");
        var mail4 = new Mail(NoOp, DefaultPriority, "mail4");

        PutMail(mail1, isAsyncPut);
        PutMail(mail2, isAsyncPut);
        PutMail(mail3, isAsyncPut);
        Assert.Null(_taskMailbox.TryTakeFromBatch());
        Assert.True(_taskMailbox.CreateBatch());

        Assert.Same(mail1, _taskMailbox.TryTakeFromBatch());

        // No existing urgent mail when put a new urgent mail
        PutMail(mailA, isAsyncPut);
        Assert.Same(mailA, _taskMailbox.TryTakeFromBatch());
        PutMail(mailB, isAsyncPut);
        Assert.Same(mailB, _taskMailbox.TryTake(DefaultPriority));
        PutMail(mailC, isAsyncPut);
        Assert.Same(mailC, _taskMailbox.Take(DefaultPriority));

        PutMail(mail4, isAsyncPut);

        Assert.Same(mail2, _taskMailbox.TryTakeFromBatch());
        Assert.Same(mail3, _taskMailbox.TryTakeFromBatch());
        Assert.Null(_taskMailbox.TryTakeFromBatch());

        Assert.Same(mail4, _taskMailbox.TryTake(DefaultPriority));
    }

    // ------------------------------------------------------------------------
    //  Not in Java
    // ------------------------------------------------------------------------

    /// <summary>Not in Java: other threads can only add mails.</summary>
    [Fact]
    public void TestOtherThreads()
    {
        ITaskMailbox mailbox = _taskMailbox;
        TestThread.Start(() =>
        {
            Assert.False(mailbox.IsMailboxThread());
            Assert.Equal(State.Open, mailbox.GetState());
            mailbox.Put(new Mail(NoOp, DefaultPriority, "mail"));
            Assert.Equal(1, mailbox.Size);

            Assert.Throws<InvalidOperationException>(() => mailbox.HasMail());
            Assert.Throws<InvalidOperationException>(() => mailbox.TryTake(DefaultPriority));
            Assert.Throws<InvalidOperationException>(() => mailbox.Take(DefaultPriority));
            Assert.Throws<InvalidOperationException>(() => mailbox.CreateBatch());
            Assert.Throws<InvalidOperationException>(() => mailbox.TryTakeFromBatch());
            Assert.Throws<InvalidOperationException>(mailbox.Quiesce);
            Assert.Throws<InvalidOperationException>(() => mailbox.Close());
        }).Sync();
        Assert.True(mailbox.IsMailboxThread());

        mailbox.Quiesce();
        TestThread.Start(() => Assert.Equal(State.Quiesced, mailbox.GetState())).Sync();
        Assert.Single(mailbox.Close());
        Assert.Empty(mailbox.Close());
        mailbox.Quiesce();
        TestThread.Start(() => Assert.Equal(State.Closed, mailbox.GetState())).Sync();
        Assert.Equal(
            "Mailbox is in state Closed, but is required to be in state Open or Quiesced for take "
                + "operations.",
            Assert.Throws<MailboxClosedException>(() => mailbox.TryTakeFromBatch()).Message);
        Assert.Equal(
            "Mailbox is in state Closed, but is required to be in state Open for put operations.",
            Assert.Throws<MailboxClosedException>(
                () => mailbox.Put(new Mail(NoOp, DefaultPriority, "mail"))).Message);
    }

    /// <summary>Not in Java: a thread that waits for a mail can be interrupted, and can wait again
    /// afterwards.</summary>
    [Fact]
    public void TestTakeIsInterruptible()
    {
        ITaskMailbox? mailbox = null;
        using var isInterrupted = new ManualResetEventSlim();
        var expected = new Mail(NoOp, DefaultPriority, "mail");
        TestThread thread = TestThread.Start(() =>
        {
            mailbox = new TaskMailboxImpl();
            Assert.Throws<ThreadInterruptedException>(() => mailbox.Take(DefaultPriority));
            isInterrupted.Set();
            Assert.Same(expected, mailbox.Take(DefaultPriority));
        });
        thread.WaitUntilWaiting();
        thread.Interrupt();
        isInterrupted.Wait();
        thread.WaitUntilWaiting();

        // a mail with a lower priority does not end the waiting
        mailbox!.Put(new Mail(NoOp, DefaultPriority - 1, "other"));
        mailbox.Put(expected);

        thread.Sync();
    }

    /// <summary>Not in Java: the mails that are still in the batch are drained first, and a mail that can be
    /// deferred has the lowest priority.</summary>
    [Fact]
    public void TestDeferrableMail()
    {
        var deferrable = new Mail(IMailboxExecutor.IMailOptions.Deferrable(), NoOp, 5, "deferrable");
        _taskMailbox.Put(deferrable);

        Assert.Equal(MinPriority, deferrable.Priority);
        Assert.Null(_taskMailbox.TryTake(DefaultPriority));
        Assert.True(_taskMailbox.HasMail());
        Assert.Same(deferrable, _taskMailbox.TryTake(MinPriority));
        Assert.False(_taskMailbox.HasMail());
    }

    /// <summary>Not in Java: the description of a mail is only formatted if it has arguments, so that a text
    /// can have braces.</summary>
    [Fact]
    public void TestDescription()
    {
        Assert.Equal("mail 1.5 of a", new Mail(NoOp, 0, "mail {0} of {1}", 1.5, "a").ToString());
        Assert.Equal("""{"id": 1}""", new Mail(NoOp, 0, """{"id": 1}""").ToString());
    }

    private void PutMail(Mail mail, bool isAsyncPut)
    {
        if (isAsyncPut)
        {
            TestThread.Start(() => _taskMailbox.Put(mail)).Sync();
        }
        else
        {
            _taskMailbox.Put(mail);
        }
    }

    private static IMailboxExecutor.IMailOptions Urgent() => IMailboxExecutor.IMailOptions.Urgent();
}
