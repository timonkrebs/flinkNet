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

using System.Diagnostics.CodeAnalysis;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Runtime.Rpc.Local;

/// <summary>
/// The threads of an RPC service. They are shared by all endpoints of the service.
///
/// <para>The .NET thread pool is not used, so that the endpoints also work when user code blocks its threads,
/// and because the service can be given a number of threads and their priority. Only what still has to be
/// done after the service has been closed runs there.</para>
///
/// <para>PORT NOTE: the threads do not keep the program running, as usual in .NET. In Java, a program only
/// ends once its services are closed.</para>
/// </summary>
/// <param name="name">The name of the service, which the names of the threads start with</param>
/// <param name="maxThreads">The number of threads. They are created when they are needed.</param>
/// <param name="priority">The priority of the threads</param>
internal sealed class RpcDispatcher(string name, int maxThreads, ThreadPriority priority)
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(RpcDispatcher));

    private readonly object _lock = new();
    private readonly Queue<IThreadPoolWorkItem> _work = new();
    private int _threads;

    /// <summary>How many threads wait for work, without those that have just been woken up.</summary>
    private int _idleThreads;

    private bool _isClosed;

    /// <summary>Executes the work in one of the threads.</summary>
    public void Execute(IThreadPoolWorkItem work)
    {
        int newThread = 0;
        using (Synchronized.On(_lock))
        {
            if (_isClosed)
            {
                ThreadPool.UnsafeQueueUserWorkItem(work, preferLocal: false);
                return;
            }
            _work.Enqueue(work);
            if (_idleThreads > 0)
            {
                _idleThreads--;
                Monitor.Pulse(_lock);
            }
            else if (_threads < maxThreads)
            {
                newThread = ++_threads;
            }
        }
        if (newThread > 0)
        {
            // The threads must not take over the execution context of whoever has sent the first message,
            // for example the safety net of a task for its open files.
            new Thread(Run)
            {
                IsBackground = true,
                Name = FormattableString.Invariant($"{name}-rpc-{newThread}"),
                Priority = priority,
            }.UnsafeStart();
        }
    }

    /// <summary>Executes the action in one of the threads.</summary>
    public void Execute(Action command)
    {
        ArgumentNullException.ThrowIfNull(command);
        Execute(new ActionWorkItem(command));
    }

    /// <summary>Stops the threads when they have finished their work.</summary>
    public void Close()
    {
        using (Synchronized.On(_lock))
        {
            _isClosed = true;
            Monitor.PulseAll(_lock);
        }
    }

    private void Run()
    {
        ExecutionContext context = ExecutionContext.Capture()!;
        while (TryGetWork(out IThreadPoolWorkItem? work))
        {
            work.Execute();
            SynchronizationContext.SetSynchronizationContext(null);
            ExecutionContext.Restore(context);
        }
    }

    private bool TryGetWork([NotNullWhen(true)] out IThreadPoolWorkItem? work)
    {
        using (Synchronized.On(_lock))
        {
            while (!_work.TryDequeue(out work))
            {
                if (_isClosed)
                {
                    return false;
                }
                _idleThreads++;
                Monitor.Wait(_lock);
            }
            return true;
        }
    }

    private sealed class ActionWorkItem(Action command) : IThreadPoolWorkItem
    {
        public void Execute()
        {
            try
            {
                command();
            }
            catch (Exception e)
            {
                Log.LogError(e, "Caught exception while executing {Command}.", command.Method);
            }
        }
    }
}
