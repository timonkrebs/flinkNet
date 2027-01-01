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
using Microsoft.Extensions.Logging;

namespace FlinkNet.Util;

/// <summary>
/// Logs an exception that nobody has caught, and ends the process.
///
/// <para>PORT NOTE: Java ends the process with the exit code -17. In .NET, every exception that nobody
/// catches ends it. This one is therefore thrown again where nobody can catch it, so that .NET also prints
/// it, and writes a dump if it is told to.</para>
/// </summary>
internal static class FatalExitExceptionHandler
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(FatalExitExceptionHandler));

    /// <summary>Logs the exception and ends the process. This does not wait for the end.</summary>
    public static void Handle(Exception exception)
    {
        using (Interruption.Delay())
        {
            Log.LogCritical(exception, "FATAL: nobody has caught an exception. Stopping the process...");
            ThreadPool.QueueUserWorkItem(
                static exception => ExceptionDispatchInfo.Throw(exception),
                MakeVisible(exception),
                preferLocal: false);
        }
    }

    /// <summary>Returns an exception that .NET prints. If a thread ends with a
    /// <see cref="ThreadInterruptedException"/>, it aborts the process without any message.</summary>
    internal static Exception MakeVisible(Exception exception) =>
        exception.GetType() == typeof(ThreadInterruptedException)
            ? new FlinkRuntimeException("Nobody has caught the interruption of a thread.", exception)
            : exception;
}
