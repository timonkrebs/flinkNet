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

using FlinkNet.Runtime.JobGraphs;

namespace FlinkNet.Runtime.ExecutionGraphs;

/// <summary>An instance of this class represents a snapshot of the io-related metrics of a single
/// task.</summary>
/// <param name="numBytesIn">how many bytes the task has read</param>
/// <param name="numBytesOut">how many bytes the task has written</param>
/// <param name="numRecordsIn">how many records the task has read</param>
/// <param name="numRecordsOut">how many records the task has written</param>
/// <param name="accumulateIdleTime">how long the task has waited for data, in milliseconds</param>
/// <param name="accumulateBusyTime">how long the task has worked, in milliseconds, or
/// <see cref="double.NaN"/> if this is unknown</param>
/// <param name="accumulateBackPressuredTime">how long the task has waited because of the tasks after it, in
/// milliseconds</param>
/// <param name="resultPartitionBytes">how many bytes the task has written into each partition</param>
public class IOMetrics(
    long numBytesIn,
    long numBytesOut,
    long numRecordsIn,
    long numRecordsOut,
    long accumulateIdleTime,
    double accumulateBusyTime,
    long accumulateBackPressuredTime,
    IReadOnlyDictionary<IntermediateResultPartitionID, ResultPartitionBytes>? resultPartitionBytes = null)
{
    public long NumRecordsIn { get; } = numRecordsIn;

    public long NumRecordsOut { get; } = numRecordsOut;

    public long NumBytesIn { get; } = numBytesIn;

    public long NumBytesOut { get; } = numBytesOut;

    public double AccumulateBusyTime { get; } = accumulateBusyTime;

    public long AccumulateBackPressuredTime { get; } = accumulateBackPressuredTime;

    public long AccumulateIdleTime { get; } = accumulateIdleTime;

    public IReadOnlyDictionary<IntermediateResultPartitionID, ResultPartitionBytes>? ResultPartitionBytes
    {
        get;
    } = resultPartitionBytes;
}
