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

using FlinkNet.Runtime.Concurrent;
using FlinkNet.Tests.TestUtils;
using Xunit;

namespace FlinkNet.Tests.Runtime.Concurrent;

/// <summary>Tests for <see cref="Synchronized"/>.</summary>
public class SynchronizedTest
{
    private readonly object _lock = new();

    /// <summary>A lock statement would throw a <see cref="ThreadInterruptedException"/> here.</summary>
    [Fact]
    public void TestInterruptionDoesNotKeepThreadFromTakingLock()
    {
        bool hasTakenLock = false;
        bool isInterruptedAfterwards = false;
        TestThread thread;
        lock (_lock)
        {
            thread = TestThread.Start(() =>
            {
                using (Synchronized.On(_lock))
                {
                    hasTakenLock = true;
                }

                // the interruption takes effect as soon as the thread waits for something else
                isInterruptedAfterwards =
                    Record.Exception(() => Thread.Sleep(60_000)) is ThreadInterruptedException;
            });

            // the thread has to wait again after each interruption
            for (int i = 0; i < 3; i++)
            {
                thread.WaitUntilWaiting();
                thread.Interrupt();
                Thread.Sleep(5);
            }
            Assert.False(hasTakenLock);
        }

        thread.Sync();
        Assert.True(hasTakenLock);
        Assert.True(isInterruptedAfterwards);
        Assert.False(Monitor.IsEntered(_lock));
    }

    [Fact]
    public void TestReleasesLock()
    {
        Assert.Throws<IOException>(FailWithLock);

        Assert.False(Monitor.IsEntered(_lock));

        void FailWithLock()
        {
            using (Synchronized.On(_lock))
            {
                using (Synchronized.On(_lock))
                {
                    Assert.True(Monitor.IsEntered(_lock));
                }
                Assert.True(Monitor.IsEntered(_lock));
                throw new IOException();
            }
        }
    }

    [Fact]
    public void TestWaitAndPulse()
    {
        bool isReady = false;
        TestThread thread = TestThread.Start(() =>
        {
            using (Synchronized.On(_lock))
            {
                while (!isReady)
                {
                    Monitor.Wait(_lock);
                }
            }
        });
        thread.WaitUntilWaiting();

        using (Synchronized.On(_lock))
        {
            isReady = true;
            Monitor.PulseAll(_lock);
        }
        thread.Sync();
    }
}
