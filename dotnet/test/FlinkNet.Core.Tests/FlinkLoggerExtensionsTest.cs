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

using FlinkNet.Tests.TestUtils;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests;

/// <summary>Tests for <see cref="FlinkLoggerExtensions"/>. There is no Java counterpart.</summary>
public class FlinkLoggerExtensionsTest
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(FlinkLoggerExtensionsTest));

    private static readonly Exception Failure = new InvalidOperationException();

    [Fact]
    public void TestEachLevel()
    {
        using var auditing = new LoggerAuditing(typeof(FlinkLoggerExtensionsTest), LogLevel.Trace);

        Log.LogTrace("trace {Number}", 1);
        Log.LogTrace(Failure, "trace {Number}", 2);
        Log.LogDebug("debug {Number}", 3);
        Log.LogDebug(Failure, "debug {Number}", 4);
        Log.LogInformation("information {Number}", 5);
        Log.LogInformation(Failure, "information {Number}", 6);
        Log.LogWarning("warning {Number}", 7);
        Log.LogWarning(Failure, "warning {Number}", 8);
        Log.LogError("error {Number}", 9);
        Log.LogError(Failure, "error {Number}", 10);
        Log.LogCritical("critical {Number}", 11);
        Log.LogCritical(Failure, "critical {Number}", 12);

        LogEvent[] expected =
        [
            new(LogLevel.Trace, "trace 1", null),
            new(LogLevel.Trace, "trace 2", Failure),
            new(LogLevel.Debug, "debug 3", null),
            new(LogLevel.Debug, "debug 4", Failure),
            new(LogLevel.Information, "information 5", null),
            new(LogLevel.Information, "information 6", Failure),
            new(LogLevel.Warning, "warning 7", null),
            new(LogLevel.Warning, "warning 8", Failure),
            new(LogLevel.Error, "error 9", null),
            new(LogLevel.Error, "error 10", Failure),
            new(LogLevel.Critical, "critical 11", null),
            new(LogLevel.Critical, "critical 12", Failure),
        ];
        Assert.Equal(expected, auditing.Events);
    }

    [Fact]
    public void TestLoggerOnlyGetsMessagesOfItsLevels()
    {
        ILogger logger = new SilentLogger();

        logger.LogCritical("message {Number}", 1);
        logger.LogCritical(Failure, "message {Number}", 2);
    }

    /// <summary>An interruption must not end the code that writes the message, since this can be the clean-up
    /// of a task, for example. It takes effect afterwards.</summary>
    [Fact]
    public void TestInterruptionDoesNotReachMessage()
    {
        using var auditing = new LoggerAuditing(typeof(FlinkLoggerExtensionsTest), LogLevel.Trace);

        TestInterruption.WhileItFormatsLogMessage(() => Log.LogDebug("interrupted {Value}", "once"));

        Assert.Equal("interrupted once", Assert.Single(auditing.Messages));
    }

    private sealed class SilentLogger : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => false;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) => throw new NotSupportedException();
    }
}
