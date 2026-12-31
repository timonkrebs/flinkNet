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

namespace FlinkNet.Runtime.Checkpoint;

/// <summary>A builder for <see cref="SubTaskInitializationMetrics"/>. Class is thread safe to allow using it
/// from async threads when used by state backends.</summary>
/// <param name="initializationStartTs">When the initialization has started, in milliseconds since 1970
/// (UTC).</param>
public class SubTaskInitializationMetricsBuilder(long initializationStartTs)
{
    private readonly ConcurrentDictionary<string, long> _durationMetrics = new();

    private volatile InitializationStatus _status = InitializationStatus.Failed;

    public long InitializationStartTs => initializationStartTs;

    /// <summary>This adds a custom "duration" type metric. If a metric with the given name already exists the
    /// old and the new values will be added together.</summary>
    public SubTaskInitializationMetricsBuilder AddDurationMetric(string name, long value)
    {
        _durationMetrics.AddOrUpdate(name, value, (_, oldValue) => oldValue + value);
        return this;
    }

    public SubTaskInitializationMetricsBuilder SetStatus(InitializationStatus status)
    {
        _status = status;
        return this;
    }

    public SubTaskInitializationMetrics Build() => Build(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

    public SubTaskInitializationMetrics Build(long endTs) =>
        new(initializationStartTs, endTs, new Dictionary<string, long>(_durationMetrics), _status);
}
