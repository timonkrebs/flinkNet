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
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Concurrent;

/// <summary>
/// A thread that waits for a number of entries and calls each when it is due: in the order of their due
/// times, or in the order in which they were added if these are the same. It never calls an entry too early.
/// The thread is created with the first entry.
///
/// <para>The timers of .NET are not used, since they have no such order. Moreover, they need a free thread of
/// the .NET thread pool, so they are late when user code blocks its threads.</para>
/// </summary>
/// <param name="name">The name of the thread</param>
internal sealed class TimerThread(string name) : IDisposable
{
    /// <summary>The queue is not cleaned up as long as it has fewer removed entries.</summary>
    private const int MinRemovedForCleanUp = 100;

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(TimerThread));

    private readonly object _lock = new();
    private readonly PriorityQueue<Entry, (long DueTime, long Number)> _entries = new();
    private long _nextNumber;
    private bool _isStarted;
    private volatile bool _isClosed;

    /// <summary>How many entries have been removed, but are still in the queue. Their number can be a bit off
    /// while other threads are removing some.</summary>
    private int _removed;

    /// <summary>Whether no entry is called any more.</summary>
    public bool IsClosed => _isClosed;

    /// <summary>Returns the time at which an entry with the given delay is due.</summary>
    /// <param name="delay">The time from now. If it is negative, the entry is due immediately.</param>
    public static long GetDueTime(TimeSpan delay) => Add(Stopwatch.GetTimestamp(), delay);

    /// <summary>Adds a time span to a due time.</summary>
    public static long Add(long dueTime, TimeSpan delay)
    {
        double ticks = Math.Ceiling(Math.Max(0, delay.TotalSeconds) * Stopwatch.Frequency);
        return dueTime + (long)Math.Min(ticks, long.MaxValue / 2.0);
    }

    /// <summary>Adds an entry that is called after the given delay.</summary>
    /// <returns>false if this object has been closed. The entry is not called then.</returns>
    public bool TryAdd(Entry entry, TimeSpan delay) => TryAdd(entry, GetDueTime(delay));

    /// <summary>Adds an entry that is called at the given time (see <see cref="GetDueTime"/>).</summary>
    /// <returns>false if this object has been closed. The entry is not called then.</returns>
    public bool TryAdd(Entry entry, long dueTime)
    {
        bool startThread;
        lock (_lock)
        {
            if (_isClosed)
            {
                return false;
            }
            if (Volatile.Read(ref _removed) > Math.Max(MinRemovedForCleanUp, _entries.Count / 2))
            {
                CleanUp();
            }
            entry.OnAdded(this);
            _entries.Enqueue(entry, (dueTime, _nextNumber++));
            startThread = !_isStarted;
            _isStarted = true;
            if (_entries.Peek() == entry)
            {
                Monitor.Pulse(_lock); // the thread has to wait for a shorter time than so far
            }
        }
        if (startThread)
        {
            new Thread(Run) { IsBackground = true, Name = name }.UnsafeStart();
        }
        return true;
    }

    /// <summary>Stops the thread. The remaining entries are told that they are not called any more.</summary>
    public void Dispose()
    {
        var remaining = new List<Entry>();
        lock (_lock)
        {
            if (_isClosed)
            {
                return;
            }
            _isClosed = true;
            while (_entries.TryDequeue(out Entry? entry, out _))
            {
                remaining.Add(entry);
            }
            Monitor.Pulse(_lock);
        }
        foreach (Entry entry in remaining.Where(entry => entry.TryTake()))
        {
            Call(entry.OnClosed);
        }
    }

    /// <summary>Releases the memory of the entries that have been removed.</summary>
    private void CleanUp()
    {
        (Entry, (long, long))[] waiting =
            _entries.UnorderedItems.Where(item => item.Element.IsWaiting).ToArray();
        Interlocked.Add(ref _removed, waiting.Length - _entries.Count);
        _entries.Clear();
        _entries.EnqueueRange(waiting);
    }

    private void Run()
    {
        while (WaitForNext() is { } entry)
        {
            if (entry.TryTake())
            {
                Call(entry.OnDue);
            }
            else
            {
                Interlocked.Decrement(ref _removed);
            }
        }
    }

    /// <summary>Waits until an entry is due, and removes it from the queue.</summary>
    /// <returns>null if this object has been closed</returns>
    private Entry? WaitForNext()
    {
        lock (_lock)
        {
            while (!_isClosed)
            {
                if (!_entries.TryPeek(out _, out (long DueTime, long Number) next))
                {
                    Monitor.Wait(_lock);
                    continue;
                }
                long remaining = next.DueTime - Stopwatch.GetTimestamp();
                if (remaining <= 0)
                {
                    return _entries.Dequeue();
                }
                double milliseconds = Math.Ceiling(remaining * 1000.0 / Stopwatch.Frequency);
                Monitor.Wait(_lock, (int)Math.Min(milliseconds, int.MaxValue));
            }
            return null;
        }
    }

    private static void Call(Action callback)
    {
        try
        {
            callback();
        }
        catch (Exception e)
        {
            Log.LogError(e, "Caught exception while executing a timer.");
        }
    }

    /// <summary>Something that waits for its due time.</summary>
    public abstract class Entry
    {
        private TimerThread? _thread;
        private int _isWaiting;

        internal bool IsWaiting => Volatile.Read(ref _isWaiting) == 1;

        /// <summary>Called when the entry is due. This has to be fast, since the other entries wait for
        /// it.</summary>
        protected internal abstract void OnDue();

        /// <summary>Called if the <see cref="TimerThread"/> has been closed before the entry was
        /// due.</summary>
        protected internal abstract void OnClosed();

        internal void OnAdded(TimerThread thread)
        {
            _thread = thread;
            Volatile.Write(ref _isWaiting, 1);
        }

        /// <summary>Makes sure that only one thread calls or removes the entry.</summary>
        internal bool TryTake() => Interlocked.Exchange(ref _isWaiting, 0) == 1;

        /// <summary>Removes the entry, so that it is not called any more.</summary>
        /// <returns>false if it does not wait any more</returns>
        protected bool TryRemove()
        {
            if (!TryTake())
            {
                return false;
            }
            Interlocked.Increment(ref _thread!._removed);
            return true;
        }
    }
}
