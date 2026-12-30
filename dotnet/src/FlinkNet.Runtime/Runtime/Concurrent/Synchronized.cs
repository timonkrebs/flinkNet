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

namespace FlinkNet.Runtime.Concurrent;

/// <summary>
/// Takes locks in the same way as Java's <c>synchronized</c>, which cannot be interrupted.
///
/// <para>The <c>lock</c> statement of C# throws a <see cref="ThreadInterruptedException"/> if it has to wait
/// for the lock and <see cref="Thread.Interrupt"/> is called. The thread of a task can be interrupted at any
/// time, in order to cancel the task. If this kept it from returning a buffer to its pool, for example, the
/// buffer would be lost.</para>
/// </summary>
internal static class Synchronized
{
    /// <summary>
    /// Takes a lock, and releases it when the returned object is disposed.
    ///
    /// <code>
    /// using (Synchronized.On(_lock))
    /// {
    ///     ...
    /// }
    /// </code>
    ///
    /// <para>If the thread is interrupted while it waits for the lock, it takes the lock nevertheless. The
    /// exception is thrown as soon as the thread waits for something else.</para>
    /// </summary>
    public static Scope On(object lockObject)
    {
        if (!Monitor.TryEnter(lockObject))
        {
            Wait(lockObject);
        }
        return new Scope(lockObject);
    }

    private static void Wait(object lockObject)
    {
        bool isInterrupted = false;
        while (true)
        {
            try
            {
                Monitor.Enter(lockObject);
                break;
            }
            catch (ThreadInterruptedException)
            {
                isInterrupted = true;
            }
        }

        if (isInterrupted)
        {
            Thread.CurrentThread.Interrupt();
        }
    }

    /// <summary>Holds a lock until it is disposed.</summary>
    public readonly ref struct Scope(object lockObject)
    {
        public void Dispose() => Monitor.Exit(lockObject);
    }
}
