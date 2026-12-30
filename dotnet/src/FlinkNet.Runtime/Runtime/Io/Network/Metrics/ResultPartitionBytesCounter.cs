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

using FlinkNet.Metrics;
using FlinkNet.Runtime.ExecutionGraphs;

namespace FlinkNet.Runtime.Io.Network.Metrics;

/// <summary>This counter will count the data size of a partition.</summary>
public class ResultPartitionBytesCounter
{
    /// <summary>The data size of each subpartition.</summary>
    private readonly ICounter[] _subpartitionBytes;

    public ResultPartitionBytesCounter(int numSubpartitions)
    {
        _subpartitionBytes = new ICounter[numSubpartitions];
        for (int i = 0; i < numSubpartitions; ++i)
        {
            _subpartitionBytes[i] = new SimpleCounter();
        }
    }

    public void Inc(int targetSubpartition, long bytes) => _subpartitionBytes[targetSubpartition].Inc(bytes);

    public void IncAll(long bytes)
    {
        foreach (ICounter counter in _subpartitionBytes)
        {
            counter.Inc(bytes);
        }
    }

    public ResultPartitionBytes CreateSnapshot() =>
        new(Array.ConvertAll(_subpartitionBytes, counter => counter.Count));
}
