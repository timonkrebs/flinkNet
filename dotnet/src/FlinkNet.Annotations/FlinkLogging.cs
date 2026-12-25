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

using FlinkNet.Annotations;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace FlinkNet;

/// <summary>
/// The logging of Flink. By default, nothing is logged. To get the messages, set
/// <see cref="LoggerFactory"/> when the program starts, for example to write them to the console:
///
/// <code>
/// // requires the package Microsoft.Extensions.Logging.Console
/// FlinkLogging.LoggerFactory = LoggerFactory.Create(logging => logging.AddConsole());
/// </code>
///
/// <para>PORT NOTE: takes the place of SLF4J, which finds the library for logging on the class
/// path.</para>
/// </summary>
[PublicEvolving]
public static class FlinkLogging
{
    private static volatile ILoggerFactory s_loggerFactory = NullLoggerFactory.Instance;

    /// <summary>Creates the loggers of Flink. It is used by the whole process, also by classes that have
    /// already been in use before it was set.</summary>
    public static ILoggerFactory LoggerFactory
    {
        get => s_loggerFactory;
        set
        {
            ArgumentNullException.ThrowIfNull(value);
            s_loggerFactory = value;
        }
    }

    /// <summary>Returns the logger of a class of Flink. It can be kept in a static field, since it always
    /// writes to the current <see cref="LoggerFactory"/>.</summary>
    /// <param name="type">The class whose messages are logged. Its name is the category.</param>
    [Internal]
    public static ILogger CreateLogger(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return new CurrentLogger(type);
    }

    private sealed class CurrentLogger(Type type) : ILogger
    {
        private volatile FactoryAndLogger? _last;

        private ILogger Logger
        {
            get
            {
                ILoggerFactory factory = LoggerFactory;
                FactoryAndLogger? last = _last;
                if (last?.Factory != factory)
                {
                    _last = last = new FactoryAndLogger(factory, CreateLogger(factory));
                }
                return last.Logger;
            }
        }

        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => Logger.BeginScope(state);

        public bool IsEnabled(LogLevel logLevel) => Logger.IsEnabled(logLevel);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter) =>
            Logger.Log(logLevel, eventId, state, exception, formatter);

        private ILogger CreateLogger(ILoggerFactory factory)
        {
            try
            {
                return factory.CreateLogger(type);
            }
            catch (ObjectDisposedException)
            {
                // The program disposes its factory at the end. A job that is still running then must not
                // fail because of a message.
                return NullLogger.Instance;
            }
        }

        private sealed record FactoryAndLogger(ILoggerFactory Factory, ILogger Logger);
    }
}
