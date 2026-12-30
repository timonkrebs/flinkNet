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

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Tests.TestUtils.Logging;

/// <summary>An event that was logged.</summary>
/// <param name="Level">Its level</param>
/// <param name="Message">Its message</param>
/// <param name="Exception">Its exception, if there is one</param>
/// <param name="ContextData">The attributes of the logging scopes around it, separated by commas</param>
public sealed record LogEvent(LogLevel Level, string Message, Exception? Exception, string ContextData = "");

/// <summary>
/// Utility for auditing logged messages. Port of Java's LoggerAuditingExtension.
///
/// <para>The tests run in parallel, so the messages can also be those of other tests. A test should
/// therefore look for something that only its own messages contain.</para>
/// </summary>
public sealed class LoggerAuditing : IDisposable
{
    private static readonly ConcurrentDictionary<LoggerAuditing, bool> Active = new();
    private static readonly AsyncLocal<Scope?> CurrentScope = new();

    private readonly ConcurrentQueue<LogEvent> _events = new();
    private readonly string _category;
    private readonly LogLevel _level;

    /// <summary>Records the messages of a class until this object is disposed.</summary>
    /// <param name="type">The class that logs the messages.</param>
    /// <param name="level">The lowest level of the messages that are recorded.</param>
    public LoggerAuditing(Type type, LogLevel level)
    {
        _category = ((Logger)new Factory().CreateLogger(type)).Category;
        _level = level;
        Active[this] = true;
    }

    public IReadOnlyList<LogEvent> Events => _events.ToArray();

    public IReadOnlyList<string> Messages => _events.Select(logEvent => logEvent.Message).ToArray();

    [ModuleInitializer]
    internal static void Install() => FlinkLogging.LoggerFactory = new Factory();

    public void Dispose() => Active.TryRemove(this, out _);

    private sealed class Factory : ILoggerFactory
    {
        public ILogger CreateLogger(string categoryName) => new Logger(categoryName);

        public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();

        public void Dispose()
        {
        }
    }

    private sealed class Logger(string category) : ILogger
    {
        public string Category { get; } = category;

        public IDisposable BeginScope<TState>(TState state)
            where TState : notnull => CurrentScope.Value = new Scope(CurrentScope.Value, state);

        public bool IsEnabled(LogLevel logLevel) =>
            Active.Keys.Any(auditing => auditing._category == Category && logLevel >= auditing._level);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            foreach (LoggerAuditing auditing in Active.Keys)
            {
                if (auditing._category == Category && logLevel >= auditing._level)
                {
                    auditing._events.Enqueue(
                        new LogEvent(
                            logLevel,
                            formatter(state, exception),
                            exception,
                            string.Join(", ", Scope.GetAttributes(CurrentScope.Value))));
                }
            }
        }
    }

    /// <summary>Adds attributes to the messages until it is disposed.</summary>
    private sealed class Scope(Scope? parent, object state) : IDisposable
    {
        public static IEnumerable<string> GetAttributes(Scope? scope) =>
            scope is null ? [] : scope.GetAttributes();

        public void Dispose() => CurrentScope.Value = parent;

        private IEnumerable<string> GetAttributes() =>
            GetAttributes(parent)
                .Concat(
                    ((IEnumerable<KeyValuePair<string, object?>>)state)
                        .Select(attribute => $"{attribute.Key}={attribute.Value}"));
    }
}
