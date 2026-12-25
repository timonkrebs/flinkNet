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

namespace FlinkNet.Metrics.Groups;

/// <summary>
/// Pre-defined metrics for the committer of a sink.
///
/// <para>You should only update the metrics in the main operator thread.</para>
/// </summary>
[PublicEvolving]
public interface ISinkCommitterMetricGroup : IOperatorMetricGroup
{
    /// <summary>The total number of committables arrived.</summary>
    ICounter NumCommittablesTotalCounter { get; }

    /// <summary>The total number of committable failures.</summary>
    ICounter NumCommittablesFailureCounter { get; }

    /// <summary>The total number of committable retries.</summary>
    ICounter NumCommittablesRetryCounter { get; }

    /// <summary>The total number of successful committables.</summary>
    ICounter NumCommittablesSuccessCounter { get; }

    /// <summary>The total number of already committed committables.</summary>
    ICounter NumCommittablesAlreadyCommittedCounter { get; }

    /// <summary>The pending committables.</summary>
    void SetCurrentPendingCommittablesGauge(IGauge<int> currentPendingCommittablesGauge);
}
