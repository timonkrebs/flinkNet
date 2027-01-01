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

using System.Collections;
using System.Reflection;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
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

    /// <summary>
    /// Runs an action that writes a log message in an interrupted thread, while another one holds the locks
    /// of the logging library. The library needs them in order to remember the format of each message.
    /// </summary>
    public static void WhileItFormatsLogMessage(Action action)
    {
        Type messages = typeof(ILogger).Assembly.GetType(
            "Microsoft.Extensions.Logging.FormattedLogValues", throwOnError: true)!;
        object formats = GetField(messages, "s_formatters").GetValue(null)!;

        bool isInterruptedAfterwards = false;
        TestThread thread;
        // the locks can only be replaced by the one that holds the first of them
        lock (GetLocks()[0])
        {
            object[] locks = GetLocks();
            Array.ForEach(locks, Monitor.Enter);
            try
            {
                ((IDictionary)formats).Clear();
                GetField(messages, "s_count").SetValue(null, 0);
                thread = TestThread.Start(() =>
                {
                    Interruption.Interrupt(Thread.CurrentThread);
                    action();
                    isInterruptedAfterwards = Interruption.Clear();
                });
                // If the interruption ends the thread, this fails as well, but without the reason.
                Record.Exception(thread.WaitUntilBlocked);
            }
            finally
            {
                Array.ForEach(locks, Monitor.Exit);
            }
        }

        thread.Sync();
        Assert.True(isInterruptedAfterwards);

        object[] GetLocks()
        {
            object tables = GetField(formats.GetType(), "_tables").GetValue(formats)!;
            return (object[])GetField(tables.GetType(), "_locks").GetValue(tables)!;
        }
    }

    private static FieldInfo GetField(Type type, string name) =>
        type.GetField(name, BindingFlags.Static | BindingFlags.Instance | BindingFlags.NonPublic)
            ?? throw new MissingFieldException(type.FullName, name);
}
