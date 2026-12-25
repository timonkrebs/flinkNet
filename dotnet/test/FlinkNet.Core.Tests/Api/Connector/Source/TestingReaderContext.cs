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

using FlinkNet.Api.Connector.Source;
using FlinkNet.Metrics.Groups;

namespace FlinkNet.Tests.Api.Connector.Source;

using Configuration = FlinkNet.Configuration.Configuration;

/// <summary>A reader context that records the messages to the enumerator.</summary>
internal sealed class TestingReaderContext : ISourceReaderContext
{
    public int NumSplitRequests { get; private set; }

    public List<ISourceEvent> SentEvents { get; } = [];

    public string LocalHostName => "localhost";

    public int IndexOfSubtask => 0;

    public int CurrentParallelism => 1;

    public ISourceReaderMetricGroup GetMetricGroup() =>
        UnregisteredMetricsGroup.CreateSourceReaderMetricGroup();

    public Configuration GetConfiguration() => new();

    public void SendSplitRequest() => NumSplitRequests++;

    public void SendSourceEventToCoordinator(ISourceEvent sourceEvent) => SentEvents.Add(sourceEvent);
}
