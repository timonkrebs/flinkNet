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

using System.Collections.Concurrent;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Runtime.Io.Network.Api;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Runtime.Tasks.Mailbox;
using Xunit;
using IProcessingTimeCallback = FlinkNet.Api.Common.Operators.IProcessingTimeService.IProcessingTimeCallback;
using IProcessingTimeService = FlinkNet.Streaming.Runtime.Tasks.IProcessingTimeService;

namespace FlinkNet.Tests.Streaming.Runtime.Tasks;

/// <summary>Tests for <see cref="StreamOperatorWrapper"/>.</summary>
public sealed class StreamOperatorWrapperTest : IDisposable
{
    private const int NumOperators = 3;

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private readonly SystemProcessingTimeService _timerService = new(_ => { });

    private readonly TaskMailboxImpl _mailbox = new(Thread.CurrentThread);

    private readonly List<StreamOperatorWrapper> _operatorWrappers = [];

    private readonly ConcurrentQueue<string> _output = [];

    public StreamOperatorWrapperTest()
    {
        // initialize operator wrappers
        for (int i = 0; i < NumOperators; i++)
        {
            var mailboxExecutor = new MailboxExecutorImpl(_mailbox, i);
            var timerMailController = new TimerMailController(mailboxExecutor);
            var processingTimeService =
                new ProcessingTimeServiceImpl(_timerService, timerMailController.WrapCallback);
            var streamOperator = new TestOneInputStreamOperator(
                "Operator" + i, _output, processingTimeService, mailboxExecutor, timerMailController);
            _operatorWrappers.Add(
                new StreamOperatorWrapper(streamOperator, processingTimeService, mailboxExecutor, i == 0));
        }

        for (int i = 1; i < NumOperators; i++)
        {
            _operatorWrappers[i - 1].Next = _operatorWrappers[i];
            _operatorWrappers[i].Previous = _operatorWrappers[i - 1];
        }
    }

    public void Dispose() => _timerService.ShutdownService();

    [Fact]
    public void TestFinish()
    {
        _operatorWrappers[0].Finish(StopMode.Drain);

        List<string> expected = [];
        for (int i = 0; i < NumOperators; i++)
        {
            string prefix = $"[Operator{i}]";
            expected.Add(prefix + ": End of input");
            expected.Add(prefix + ": Timer that was in mailbox before closing operator");
            expected.Add(prefix + ": Bye");
            expected.Add(prefix + ": Mail to put in mailbox when finishing operator");
        }

        // the input of the first operator is ended by the task
        Assert.Equal(expected.Skip(2), _output);
    }

    /// <summary>Not in Java: without draining, the operators are not finished, but their mails still
    /// run.</summary>
    [Fact]
    public void TestFinishWithoutDraining()
    {
        IMailboxExecutor mailboxExecutor = new MailboxExecutorImpl(_mailbox, 1);
        mailboxExecutor.Execute(() => _output.Enqueue("Mail"), "mail");

        _operatorWrappers[0].Finish(StopMode.NoDrain);

        Assert.Equal(["Mail"], _output);
        IProcessingTimeService service = GetOperator(_operatorWrappers[2]).ProcessingTimeService;
        Assert.False(service.RegisterTimer(0, _ => _output.Enqueue("Timer")).Completion.IsCompleted);
    }

    /// <summary>Not in Java: a timer that is already running can still send its mail to an operator, and even
    /// wait for it. This mail runs before the operator finishes.</summary>
    [Fact]
    public void TestFinishWaitsForRunningTimers()
    {
        using var timerRuns = new ManualResetEventSlim();
        IMailboxExecutor mailboxExecutor = new MailboxExecutorImpl(_mailbox, 0);
        IProcessingTimeService service = new ProcessingTimeServiceImpl(_timerService, callback => callback);
        service.RegisterTimer(
            0,
            _ =>
            {
                timerRuns.Set();
                Thread.Sleep(30);
                using var mailHasRun = new ManualResetEventSlim();
                mailboxExecutor.Execute(
                    () =>
                    {
                        _output.Enqueue("Timer");
                        mailHasRun.Set();
                    },
                    "timer");
                mailHasRun.Wait(Limit);
            });
        var wrapper = new StreamOperatorWrapper(
            new FinishingOperator(() => _output.Enqueue("Finish")), service, mailboxExecutor, true);
        Assert.True(timerRuns.Wait(Limit));

        wrapper.Finish(StopMode.Drain);

        Assert.Equal(["Timer", "Finish"], _output);
    }

    [Fact]
    public void TestFinishingOperatorWithException()
    {
        var operatorWrapper = new StreamOperatorWrapper(
            new FinishingOperator(() => throw new IOException("test exception at finishing")),
            null,
            new MailboxExecutorImpl(_mailbox, int.MaxValue - 1),
            true);

        var e = Assert.Throws<IOException>(() => operatorWrapper.Finish(StopMode.Drain));

        Assert.Equal("test exception at finishing", e.Message);
    }

    [Fact]
    public void TestReadIterator()
    {
        // traverse operators in forward order
        Assert.Equal(
            _operatorWrappers, StreamOperatorWrapper.ReadIterator(_operatorWrappers[0], reverse: false));

        // traverse operators in reverse order
        Assert.Equal(
            Enumerable.Reverse(_operatorWrappers),
            StreamOperatorWrapper.ReadIterator(_operatorWrappers[^1], reverse: true));

        Assert.Empty(StreamOperatorWrapper.ReadIterator(null, reverse: false));
    }

    private static TestOneInputStreamOperator GetOperator(StreamOperatorWrapper operatorWrapper) =>
        Assert.IsType<TestOneInputStreamOperator>(operatorWrapper.StreamOperator);

    /// <summary>Lets the timers of an operator run in the mailbox, and tells when they are there.</summary>
    private sealed class TimerMailController(IMailboxExecutor mailboxExecutor)
    {
        private readonly ConcurrentDictionary<IProcessingTimeCallback, TimerMailCallback> _callbacks = [];

        public TimerMailCallback? GetCallback(IProcessingTimeCallback callback) =>
            _callbacks.GetValueOrDefault(callback);

        public IProcessingTimeCallback WrapCallback(IProcessingTimeCallback callback) =>
            _callbacks.GetOrAdd(callback, _ => new TimerMailCallback(mailboxExecutor, callback));
    }

    private sealed class TimerMailCallback(IMailboxExecutor mailboxExecutor, IProcessingTimeCallback callback)
        : IProcessingTimeCallback
    {
        public ManualResetEventSlim InMailbox { get; } = new();

        public void OnProcessingTime(long time)
        {
            mailboxExecutor.Execute(() => callback.OnProcessingTime(time), "Timer callback");
            InMailbox.Set();
        }
    }

    private sealed class RecordingCallback(ConcurrentQueue<string> output, string message)
        : IProcessingTimeCallback
    {
        public void OnProcessingTime(long time) => output.Enqueue(message);
    }

    private sealed class TestOneInputStreamOperator
        : AbstractStreamOperator<string>, IOneInputStreamOperator<string, string>, IBoundedOneInput
    {
        private readonly string _name;

        private readonly ConcurrentQueue<string> _output;

        private readonly IMailboxExecutor _mailboxExecutor;

        private readonly TimerMailController _timerMailController;

        public TestOneInputStreamOperator(
            string name,
            ConcurrentQueue<string> output,
            IProcessingTimeService processingTimeService,
            IMailboxExecutor mailboxExecutor,
            TimerMailController timerMailController)
        {
            _name = name;
            _output = output;
            _mailboxExecutor = mailboxExecutor;
            _timerMailController = timerMailController;
            ProcessingTimeService = processingTimeService;
            processingTimeService.RegisterTimer(long.MaxValue, Record("Timer not triggered"));
        }

        private RecordingCallback Record(string message) => new(_output, $"[{_name}]: {message}");

        public void ProcessElement(StreamRecord<string> element)
        {
        }

        public void EndInput()
        {
            _output.Enqueue($"[{_name}]: End of input");
            RecordingCallback callback = Record("Timer that was in mailbox before closing operator");
            ProcessingTimeService.RegisterTimer(0, callback);
            Assert.True(_timerMailController.GetCallback(callback)!.InMailbox.Wait(Limit));
        }

        public override void Finish()
        {
            RecordingCallback callback = Record("Timer to put in mailbox when finishing operator");
            Assert.NotNull(ProcessingTimeService.RegisterTimer(0, callback));
            Assert.Null(_timerMailController.GetCallback(callback));

            _mailboxExecutor.Execute(
                () => _output.Enqueue($"[{_name}]: Mail to put in mailbox when finishing operator"), "");

            _output.Enqueue($"[{_name}]: Bye");
        }
    }

    private sealed class FinishingOperator(Action finish) : AbstractStreamOperator<string>
    {
        public override void Finish() => finish();
    }
}
