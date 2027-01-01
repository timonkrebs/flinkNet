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
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace FlinkNet.Tests;

/// <summary>Tests for <see cref="FlinkLogging"/>. There is no Java counterpart.</summary>
public sealed class FlinkLoggingTest : IDisposable
{
    public void Dispose() => FlinkLogging.LoggerFactory = NullLoggerFactory.Instance;

    [Fact]
    public void NothingIsLoggedByDefault()
    {
        Assert.Same(NullLoggerFactory.Instance, FlinkLogging.LoggerFactory);

        ILogger logger = FlinkLogging.CreateLogger(typeof(FlinkLoggingTest));

        Assert.False(logger.IsEnabled(LogLevel.Critical));
        logger.LogCritical("message");
    }

    [Fact]
    public void ALoggerUsesTheCurrentFactory()
    {
        ILogger logger = FlinkLogging.CreateLogger(typeof(FlinkLoggingTest));
        logger.LogError("before");
        using var first = new RecordingLoggerFactory();
        using var second = new RecordingLoggerFactory();
        var exception = new InvalidOperationException();

        FlinkLogging.LoggerFactory = first;
        Assert.Same(first, FlinkLogging.LoggerFactory);
        logger.LogError(exception, "{Number} of {Total}", 1, 3);
        logger.LogWarning("2 of 3");
        FlinkLogging.LoggerFactory = second;
        logger.LogInformation("3 of 3");

        const string category = "FlinkNet.Tests.FlinkLoggingTest";
        Assert.Equal(
            [(category, LogLevel.Error, "1 of 3", exception), (category, LogLevel.Warning, "2 of 3", null)],
            first.Events);
        Assert.Equal([(category, LogLevel.Information, "3 of 3", null)], second.Events);
        Assert.Equal(1, first.NumberOfLoggers);
    }

    [Fact]
    public void TheCategoryOfAGenericClassHasNoTypeArguments()
    {
        using var factory = new RecordingLoggerFactory();
        FlinkLogging.LoggerFactory = factory;

        FlinkLogging.CreateLogger(typeof(Generic<int>)).LogError("message");

        Assert.Equal("FlinkNet.Tests.FlinkLoggingTest.Generic", Assert.Single(factory.Events).Category);
    }

    [Fact]
    public void ALoggerPassesOnLevelsAndScopes()
    {
        using var factory = new RecordingLoggerFactory(LogLevel.Warning);
        FlinkLogging.LoggerFactory = factory;
        ILogger logger = FlinkLogging.CreateLogger(typeof(FlinkLoggingTest));

        Assert.True(logger.IsEnabled(LogLevel.Warning));
        Assert.False(logger.IsEnabled(LogLevel.Information));
        Assert.Equal("scope 7", Assert.IsType<Scope>(logger.BeginScope("scope 7")).State);
    }

    /// <summary>A program disposes its factory when it ends, while threads may still log something.</summary>
    [Fact]
    public void AMessageAfterTheEndOfTheFactoryIsLost()
    {
        var factory = new RecordingLoggerFactory();
        FlinkLogging.LoggerFactory = factory;
        factory.Dispose();

        ILogger logger = FlinkLogging.CreateLogger(typeof(FlinkLoggingTest));
        logger.LogError("message");

        Assert.False(logger.IsEnabled(LogLevel.Critical));
        Assert.Empty(factory.Events);
    }

    /// <summary>A thread gets its interruption after the message. Clean-up code would otherwise end too
    /// early.</summary>
    [Fact]
    public void AMessageIsNotInterrupted()
    {
        using var factory = new RecordingLoggerFactory
        {
            OnCall = () =>
            {
                Interruption.Interrupt(Thread.CurrentThread);
                Thread.Sleep(1);
            },
        };
        FlinkLogging.LoggerFactory = factory;
        ILogger logger = FlinkLogging.CreateLogger(typeof(FlinkLoggingTest));

        logger.LogError("message");
        Assert.True(Interruption.Clear());
        Assert.True(logger.IsEnabled(LogLevel.Error));
        Assert.True(Interruption.Clear());
        Assert.NotNull(logger.BeginScope("scope"));
        Assert.True(Interruption.Clear());

        Assert.Single(factory.Events);
    }

    [Fact]
    public void NullIsRejected()
    {
        Assert.Throws<ArgumentNullException>(() => FlinkLogging.LoggerFactory = null!);
        Assert.Throws<ArgumentNullException>(() => FlinkLogging.CreateLogger(null!));
        Assert.Same(NullLoggerFactory.Instance, FlinkLogging.LoggerFactory);
    }

    private sealed class Generic<T>;

    private sealed record Scope(object State) : IDisposable
    {
        public void Dispose()
        {
        }
    }

    private sealed class RecordingLoggerFactory(LogLevel minimumLevel = LogLevel.Trace) : ILoggerFactory
    {
        private bool _isDisposed;

        public List<(string Category, LogLevel Level, string Message, Exception? Exception)> Events { get; } =
            [];

        public int NumberOfLoggers { get; private set; }

        /// <summary>What a logger does whenever it is called.</summary>
        public Action? OnCall { get; init; }

        public ILogger CreateLogger(string categoryName)
        {
            ObjectDisposedException.ThrowIf(_isDisposed, this);
            NumberOfLoggers++;
            return new Logger(this, categoryName);
        }

        public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();

        public void Dispose() => _isDisposed = true;

        private sealed class Logger(RecordingLoggerFactory factory, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state)
                where TState : notnull
            {
                factory.OnCall?.Invoke();
                return new Scope(state);
            }

            public bool IsEnabled(LogLevel logLevel)
            {
                factory.OnCall?.Invoke();
                return logLevel >= factory.MinimumLevel;
            }

            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                factory.OnCall?.Invoke();
                factory.Events.Add((category, logLevel, formatter(state, exception), exception));
            }
        }

        private LogLevel MinimumLevel { get; } = minimumLevel;
    }
}
