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

using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;

namespace FlinkNet;

/// <summary>
/// Writes log messages. All classes of FlinkNet use these methods instead of those of
/// <see cref="LoggerExtensions"/>, since the compiler looks for extension methods in the surrounding
/// namespaces first.
///
/// <para>PORT NOTE: in Java, no interruption can keep a message from being written. In .NET, it breaks the
/// locks that the logging library needs in order to remember the format of each message. Its own methods do
/// this before they call the logger, so that <see cref="FlinkLogging"/> can't put off the interruption. The
/// callers are not prepared for an exception: a task would not be cleaned up, for example, or a buffer would
/// get lost.</para>
/// </summary>
internal static class FlinkLoggerExtensions
{
    public static void LogTrace(this ILogger logger, string message, params object?[] args) =>
        Write(logger, LogLevel.Trace, null, message, args);

    public static void LogTrace(
        this ILogger logger, Exception? exception, string message, params object?[] args) =>
        Write(logger, LogLevel.Trace, exception, message, args);

    public static void LogDebug(this ILogger logger, string message, params object?[] args) =>
        Write(logger, LogLevel.Debug, null, message, args);

    public static void LogDebug(
        this ILogger logger, Exception? exception, string message, params object?[] args) =>
        Write(logger, LogLevel.Debug, exception, message, args);

    public static void LogInformation(this ILogger logger, string message, params object?[] args) =>
        Write(logger, LogLevel.Information, null, message, args);

    public static void LogInformation(
        this ILogger logger, Exception? exception, string message, params object?[] args) =>
        Write(logger, LogLevel.Information, exception, message, args);

    public static void LogWarning(this ILogger logger, string message, params object?[] args) =>
        Write(logger, LogLevel.Warning, null, message, args);

    public static void LogWarning(
        this ILogger logger, Exception? exception, string message, params object?[] args) =>
        Write(logger, LogLevel.Warning, exception, message, args);

    public static void LogError(this ILogger logger, string message, params object?[] args) =>
        Write(logger, LogLevel.Error, null, message, args);

    public static void LogError(
        this ILogger logger, Exception? exception, string message, params object?[] args) =>
        Write(logger, LogLevel.Error, exception, message, args);

    public static void LogCritical(this ILogger logger, string message, params object?[] args) =>
        Write(logger, LogLevel.Critical, null, message, args);

    public static void LogCritical(
        this ILogger logger, Exception? exception, string message, params object?[] args) =>
        Write(logger, LogLevel.Critical, exception, message, args);

    private static void Write(
        ILogger logger, LogLevel level, Exception? exception, string message, object?[] args)
    {
        using (Interruption.Delay())
        {
            if (logger.IsEnabled(level))
            {
                logger.Log(level, exception, message, args);
            }
        }
    }
}
