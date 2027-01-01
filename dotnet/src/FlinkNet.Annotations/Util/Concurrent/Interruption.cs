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

using System.Runtime.CompilerServices;

namespace FlinkNet.Util.Concurrent;

/// <summary>
/// Interrupts threads, but not in a moment in which this would do damage.
///
/// <para>In .NET, <see cref="Thread.Interrupt"/> also breaks the locks inside of .NET's own classes. For
/// example, if a thread is interrupted while it completes a <see cref="Task"/>, those that wait for the task
/// may never learn about it, and wait forever. A thread can therefore put off its interruption
/// (<see cref="Delay"/>). This only works if it is interrupted by <see cref="Interrupt"/>.</para>
/// </summary>
internal static class Interruption
{
    /// <summary>The threads that have been interrupted or have put off an interruption.</summary>
    private static readonly ConditionalWeakTable<Thread, State> States = new();

    [ThreadStatic]
    private static State? s_current;

    /// <summary>Interrupts a thread as soon as it no longer puts this off. If the thread waits for something,
    /// or as soon as it does so, a <see cref="ThreadInterruptedException"/> is thrown in it.</summary>
    /// <param name="thread">The thread, which can also be the current one.</param>
    public static void Interrupt(Thread thread) => GetState(thread).Interrupt(thread.Interrupt);

    /// <summary>Interrupts the current thread again, after it has caught a
    /// <see cref="ThreadInterruptedException"/> that it could not pass on.</summary>
    public static void Restore() => GetCurrentState().Interrupt(Thread.CurrentThread.Interrupt);

    /// <summary>Forgets an interruption of the current thread that has not been thrown yet. This is Java's
    /// <c>Thread.interrupted()</c>.</summary>
    /// <returns>whether there was one</returns>
    public static bool Clear()
    {
        try
        {
            Thread.Sleep(0);
            return false;
        }
        catch (ThreadInterruptedException)
        {
            return true;
        }
    }

    /// <summary>
    /// Puts off an interruption of the current thread until the returned object is disposed.
    ///
    /// <code>
    /// using (Interruption.Delay())
    /// {
    ///     ...
    /// }
    /// </code>
    /// </summary>
    public static Scope Delay()
    {
        State state = GetCurrentState();
        state.Enter();
        return new Scope(state);
    }

    private static State GetCurrentState() => s_current ??= GetState(Thread.CurrentThread);

    private static State GetState(Thread thread)
    {
        bool isInterrupted = false;
        while (true)
        {
            try
            {
                State state = States.GetValue(thread, static _ => new State());
                if (isInterrupted)
                {
                    // the current thread, which isn't always the given one
                    Restore();
                }
                return state;
            }
            catch (ThreadInterruptedException)
            {
                isInterrupted = true;
            }
        }
    }

    /// <summary>Puts off the interruption of a thread until it is disposed.</summary>
    public readonly ref struct Scope(State state)
    {
        public void Dispose() => state.Exit();
    }

    /// <summary>Knows whether a thread can be interrupted right now.</summary>
    internal sealed class State
    {
        /// <summary>The thread can be interrupted.</summary>
        private const int Free = 0;

        /// <summary>The thread is being interrupted. It has to wait for the end of this before it can put off
        /// further interruptions.</summary>
        private const int Interrupting = 1;

        /// <summary>The thread puts off interruptions.</summary>
        private const int Delaying = 2;

        /// <summary>The thread has put off an interruption.</summary>
        private const int Delayed = 3;

        private int _value = Free;

        /// <summary>How often the thread has called <see cref="Enter"/> without <see cref="Exit"/>.</summary>
        private int _depth;

        /// <summary>Whether the thread has ever been interrupted. If so, there may be an interruption that
        /// has not been thrown yet. It may also come from a function that has caught the first one, and has
        /// interrupted the thread again.</summary>
        private volatile bool _wasInterrupted;

        /// <param name="interrupt">Interrupts the thread.</param>
        public void Interrupt(Action interrupt)
        {
            while (true)
            {
                switch (Volatile.Read(ref _value))
                {
                    case Free when TryChange(Free, Interrupting):
                        _wasInterrupted = true;
                        interrupt();
                        Volatile.Write(ref _value, Free);
                        return;
                    case Delaying when TryChange(Delaying, Delayed):
                    case Delayed:
                        return;
                }
                Pause();
            }
        }

        public void Enter()
        {
            if (_depth++ > 0)
            {
                return;
            }
            while (!TryChange(Free, Delaying))
            {
                Pause();
            }
            if (_wasInterrupted && Clear())
            {
                Volatile.Write(ref _value, Delayed);
            }
        }

        public void Exit()
        {
            if (--_depth == 0 && Interlocked.Exchange(ref _value, Free) == Delayed)
            {
                Interrupt(Thread.CurrentThread.Interrupt);
            }
        }

        /// <summary>Gives other threads the time to go on. <see cref="SpinWait"/> is no alternative, because
        /// it also sleeps from time to time, and would then throw the interruption.</summary>
        private static void Pause()
        {
            Thread.SpinWait(20);
            Thread.Yield();
        }

        private bool TryChange(int from, int to) =>
            Interlocked.CompareExchange(ref _value, to, from) == from;
    }
}
