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

using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using FlinkNet.Util.Concurrent;

namespace FlinkNet.Runtime.Concurrent;

/// <summary>
/// Runs actions in threads of its own, in the order in which they were added. A thread ends when it has had
/// nothing to do for a while. Stands in for Java's <c>ThreadPoolExecutor</c>.
///
/// <para>The threads of the .NET thread pool can't be used, since they must not be interrupted. Moreover, all
/// parts of a program share them: actions that wait for a slow file system would hold up others.</para>
/// </summary>
/// <param name="name">The name of the threads. They also get a number.</param>
/// <param name="maxThreads">How many actions can run at the same time.</param>
/// <param name="idleTime">After which time without an action a thread ends.</param>
/// <param name="uncaughtExceptionHandler">Gets the exceptions of the actions. It isn't called if an action
/// has been interrupted because the threads are stopped. In Java, an action can't end with this
/// exception.</param>
internal sealed class WorkerThreadPool(
    string name, int maxThreads, TimeSpan idleTime, Action<Exception> uncaughtExceptionHandler)
{
    private readonly object _lock = new();

    private readonly Queue<Action> _waiting = new();

    private readonly HashSet<Thread> _threads = [];

    private int _numIdleThreads;

    private int _numStartedThreads;

    private volatile bool _isShutdown;

    /// <summary>How many threads there are right now.</summary>
    internal int NumThreads
    {
        get
        {
            using (Synchronized.On(_lock))
            {
                return _threads.Count;
            }
        }
    }

    /// <summary>Runs the action in one of the threads, as soon as one is free.</summary>
    /// <exception cref="InvalidOperationException">After <see cref="ShutdownNow"/>.</exception>
    public void Execute(Action action)
    {
        using (Synchronized.On(_lock))
        {
            if (_isShutdown)
            {
                throw new InvalidOperationException($"The threads '{name}' have already been stopped.");
            }
            _waiting.Enqueue(action);
            if (_waiting.Count <= _numIdleThreads)
            {
                Monitor.Pulse(_lock);
            }
            else if (_threads.Count < maxThreads)
            {
                var thread = new Thread(Run)
                {
                    IsBackground = true,
                    Name = $"{name}-thread-{++_numStartedThreads}",
                };
                _threads.Add(thread);
                // The action must not see values that belong to the flow of the current thread, such as its
                // safety net for files.
                thread.UnsafeStart();
            }
        }
    }

    /// <summary>Interrupts the actions that are running, and drops those that have not started
    /// yet.</summary>
    public void ShutdownNow()
    {
        using (Synchronized.On(_lock))
        {
            _isShutdown = true;
            foreach (Thread thread in _threads)
            {
                Interruption.Interrupt(thread);
            }
        }
    }

    private void Run()
    {
        while (TryTake(out Action? action))
        {
            try
            {
                action();
            }
            catch (ThreadInterruptedException) when (_isShutdown)
            {
                // this is how ShutdownNow() ends an action
            }
            catch (Exception e)
            {
                using (Interruption.Delay())
                {
                    uncaughtExceptionHandler(e);
                }
            }
            // an interruption of this action must not reach the next one
            Interruption.Clear();
        }
    }

    /// <summary>Waits for the next action.</summary>
    /// <returns>false if the thread has to end</returns>
    private bool TryTake([NotNullWhen(true)] out Action? action)
    {
        long start = Stopwatch.GetTimestamp();
        using (Synchronized.On(_lock))
        {
            while (!_isShutdown)
            {
                if (_waiting.TryDequeue(out action))
                {
                    return true;
                }

                TimeSpan remainingTime = idleTime - Stopwatch.GetElapsedTime(start);
                if (remainingTime <= TimeSpan.Zero)
                {
                    break;
                }

                _numIdleThreads++;
                try
                {
                    Monitor.Wait(_lock, remainingTime);
                }
                catch (ThreadInterruptedException)
                {
                    // Either the pool has been shut down, or an action has interrupted its own thread.
                }
                _numIdleThreads--;
            }

            _threads.Remove(Thread.CurrentThread);
            action = null;
            return false;
        }
    }
}
