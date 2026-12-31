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

using System.Globalization;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Operators;

using IMailOptions = IMailboxExecutor.IMailOptions;

/// <summary>Tests for the methods that <see cref="IMailboxExecutor"/> implements itself.</summary>
public class MailboxExecutorTest
{
    private readonly TestingMailboxExecutor _executor = new();

    private IMailboxExecutor Executor => _executor;

    [Fact]
    public void TestExecute()
    {
        bool executed = false;

        Executor.Execute(() => executed = true, "mail {0} of {1}", 1, null);

        Assert.False(executed);
        Assert.True(Executor.TryYield());
        Assert.True(executed);
        Assert.False(Executor.TryYield());
        Assert.Equal(["mail 1 of "], _executor.Descriptions);
        Assert.Equal([IMailOptions.Options()], _executor.Options);
    }

    [Fact]
    public async Task TestSubmit()
    {
        bool executed = false;
        Task task = Executor.Submit(
            () =>
            {
                executed = true;
            },
            "a {0}",
            1);
        Task<int> taskWithResult = Executor.Submit(() => 42, "b");
        Assert.False(task.IsCompleted);

        Executor.Yield();
        Assert.True(task.IsCompletedSuccessfully);
        Assert.True(executed);
        Assert.False(taskWithResult.IsCompleted);

        Executor.Yield();
        Assert.True(taskWithResult.IsCompletedSuccessfully);
        Assert.Equal(42, await taskWithResult);
        Assert.Equal(["a 1", "b"], _executor.Descriptions);
        await Assert.ThrowsAsync<ArgumentNullException>(() => Executor.Submit((Action)null!, "c"));
        await Assert.ThrowsAsync<ArgumentNullException>(() => Executor.Submit((Func<int>)null!, "c"));
    }

    /// <summary>Otherwise, those that wait for the result could wait forever.</summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void TestInterruptionDoesNotReachThreadThatCompletesTask(bool isFailing)
    {
        Task<int> task = Executor.Submit(() => isFailing ? throw new IOException() : 42, "a");

        TestInterruption.WhileItWaitsForContinuations(task, Executor.Yield);

        Assert.Equal(isFailing, task.IsFaulted);
        Assert.Equal(!isFailing, task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task TestSubmitFailingCommand()
    {
        var expected = new IOException();
        Task task = Executor.Submit(() => throw expected, "a");
        Task<int> taskWithResult = Executor.Submit<int>(() => throw expected, "b");

        // the exception does not fail the mailbox
        Executor.Yield();
        Executor.Yield();

        Assert.Same(expected, await Assert.ThrowsAsync<IOException>(() => task));
        Assert.Same(expected, await Assert.ThrowsAsync<IOException>(() => taskWithResult));
    }

    [Fact]
    public async Task TestContinuationDoesNotRunInMailbox()
    {
        bool inMailbox = false;
        Task<int> task = Executor.Submit(() => 1, "a");
        Task<bool> continuation = task.ContinueWith(
            _ => Volatile.Read(ref inMailbox) && Environment.CurrentManagedThreadId == _executor.ThreadId,
            TaskContinuationOptions.ExecuteSynchronously);

        Volatile.Write(ref inMailbox, true);
        Executor.Yield();
        Volatile.Write(ref inMailbox, false);

        Assert.False(await continuation);
    }

    [Fact]
    public void TestOptions()
    {
        Assert.Equal((false, false), Values(IMailOptions.Options()));
        Assert.Equal((true, false), Values(IMailOptions.Deferrable()));
        Assert.Equal((false, true), Values(IMailOptions.Urgent()));

        static (bool, bool) Values(IMailOptions options) => (options.IsDeferrable, options.IsUrgent);
    }

    private sealed class TestingMailboxExecutor : IMailboxExecutor
    {
        private readonly Queue<Action> _mails = new();

        public int ThreadId { get; } = Environment.CurrentManagedThreadId;

        public List<string> Descriptions { get; } = [];

        public List<IMailOptions> Options { get; } = [];

        public void Execute(
            IMailOptions mailOptions,
            Action command,
            string descriptionFormat,
            params object?[] descriptionArgs)
        {
            _mails.Enqueue(command);
            Options.Add(mailOptions);
            Descriptions.Add(string.Format(CultureInfo.InvariantCulture, descriptionFormat, descriptionArgs));
        }

        public void Yield() => _mails.Dequeue()();

        public bool TryYield()
        {
            if (!_mails.TryDequeue(out Action? mail))
            {
                return false;
            }
            mail();
            return true;
        }

        public bool ShouldInterrupt() => false;
    }
}
