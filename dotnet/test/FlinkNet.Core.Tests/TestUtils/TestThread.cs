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

using System.Runtime.ExceptionServices;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Tests.TestUtils;

/// <summary>
/// A thread that additionally catches exceptions and offers a joining method that re-throws them. Port of
/// Java's CheckedThread.
/// </summary>
public sealed class TestThread
{
    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(60);

    private readonly Thread _thread;
    private Exception? _exception;

    private TestThread(Action action)
    {
        _thread = new Thread(() =>
        {
            try
            {
                action();
            }
            catch (Exception e)
            {
                _exception = e;
            }
        });
        _thread.IsBackground = true;
        _thread.Start();
    }

    /// <summary>Starts a thread.</summary>
    public static TestThread Start(Action action) => new(action);

    public bool IsAlive => _thread.IsAlive;

    /// <summary>Whether the thread waits for something, for example for a buffer.</summary>
    public bool IsWaiting => (_thread.ThreadState & ThreadState.WaitSleepJoin) != 0;

    /// <summary>Interrupts the thread like the runtime does.</summary>
    public void Interrupt() => Interruption.Interrupt(_thread);

    /// <summary>Waits until the thread waits for something, for example for a buffer.</summary>
    public void WaitUntilWaiting() =>
        Assert(SpinWait.SpinUntil(() => IsWaiting || !IsAlive, Limit) && IsAlive, "does not wait");

    /// <summary>Waits until the thread waits for something and doesn't go on by itself.</summary>
    public void WaitUntilBlocked()
    {
        const int NumberOfSamples = 20;
        int samples = 0;
        Assert(SpinWait.SpinUntil(IsBlocked, Limit) && IsAlive, "is not blocked");

        bool IsBlocked()
        {
            Thread.Sleep(1);
            samples = IsWaiting ? samples + 1 : 0;
            return samples == NumberOfSamples || !IsAlive;
        }
    }

    /// <summary>Waits for the end of the thread, and throws the exception of the thread if it has
    /// failed.</summary>
    public void Sync()
    {
        Assert(_thread.Join(Limit), "still runs");
        if (_exception is not null)
        {
            ExceptionDispatchInfo.Throw(_exception);
        }
    }

    private static void Assert(bool condition, string message)
    {
        if (!condition)
        {
            throw new TimeoutException($"The thread {message}.");
        }
    }
}
