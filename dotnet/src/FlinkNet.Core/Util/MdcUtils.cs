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

using System.Collections;
using FlinkNet.Api.Common;
using Microsoft.Extensions.Logging;

namespace FlinkNet.Util;

/// <summary>
/// Utility class to add common Flink attributes to the messages that are logged (only the
/// <see cref="JobID"/> at the moment).
///
/// <para>PORT NOTE: Java uses the <c>MDC</c> of SLF4J, which belongs to a thread. Here, the attributes are in
/// a logging scope, which also applies to the code after an <c>await</c>. So there is no counterpart to the
/// executors that add the attributes to each action.</para>
/// </summary>
public static class MdcUtils
{
    public const string JobId = "flink-job-id";

    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(MdcUtils));

    /// <summary>
    /// Adds the attributes to all messages that are logged until the returned object is disposed.
    /// </summary>
    /// <param name="context">the names and values of the attributes</param>
    /// <returns>null if there is nothing to add</returns>
    public static IDisposable? WithContext(IReadOnlyDictionary<string, string> context) =>
        context.Count == 0 ? null : Log.BeginScope(new Scope(context));

    public static IReadOnlyDictionary<string, string> AsContextData(JobID jobId) =>
        new Dictionary<string, string> { [JobId] = jobId.ToHexString() };

    /// <summary>The attributes in the form that the logging libraries expect: as a list, or as
    /// text.</summary>
    internal sealed class Scope(IReadOnlyDictionary<string, string> context)
        : IEnumerable<KeyValuePair<string, object?>>
    {
        public IEnumerator<KeyValuePair<string, object?>> GetEnumerator() =>
            context.Select(entry => KeyValuePair.Create(entry.Key, (object?)entry.Value)).GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        public override string ToString() =>
            string.Join(", ", context.Select(entry => $"{entry.Key}: {entry.Value}"));
    }
}
