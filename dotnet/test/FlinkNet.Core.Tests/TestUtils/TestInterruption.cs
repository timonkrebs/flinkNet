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

using System.Reflection;
using Xunit;

namespace FlinkNet.Tests.TestUtils;

/// <summary>Interrupts threads at moments at which this could do damage.</summary>
internal static class TestInterruption
{
    /// <summary>
    /// Runs an action that needs the lock with which <see cref="Task"/> protects its continuations, and
    /// interrupts it while it waits for this lock.
    /// </summary>
    public static void WhileItWaitsForContinuations(Task future, Action action)
    {
        // there is a list, and so a lock, as soon as there are several continuations
        for (int i = 0; i < 2; i++)
        {
            future.ContinueWith(_ => { }, TaskScheduler.Default);
        }
        object continuations = Assert.IsType<List<object>>(
            typeof(Task).GetField("m_continuationObject", BindingFlags.Instance | BindingFlags.NonPublic)!
                .GetValue(future));

        bool isInterruptedAfterwards = false;
        TestThread thread;
        lock (continuations)
        {
            thread = TestThread.Start(() =>
            {
                action();

                // the interruption takes effect as soon as the thread waits for something else
                isInterruptedAfterwards =
                    Record.Exception(() => Thread.Sleep(60_000)) is ThreadInterruptedException;
            });
            thread.WaitUntilWaiting();
            thread.Interrupt();
            Thread.Sleep(5);
        }

        thread.Sync();
        Assert.True(isInterruptedAfterwards);
    }
}
