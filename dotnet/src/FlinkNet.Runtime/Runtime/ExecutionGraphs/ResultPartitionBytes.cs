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

namespace FlinkNet.Runtime.ExecutionGraphs;

/// <summary>This class represents a snapshot of the result partition bytes metrics.</summary>
public class ResultPartitionBytes
{
    public ResultPartitionBytes(long[] subpartitionBytes)
    {
        ArgumentNullException.ThrowIfNull(subpartitionBytes);
        SubpartitionBytes = subpartitionBytes;
    }

    public long[] SubpartitionBytes { get; }

    /// <summary>Merge all <see cref="ResultPartitionBytes"/> by sum up them per-subpartition.</summary>
    public static ResultPartitionBytes MergeAll(IReadOnlyList<ResultPartitionBytes> partitions)
    {
        if (partitions.Count == 0)
        {
            throw new ArgumentException("There is nothing to merge.");
        }

        long[] merged = new long[partitions[0].SubpartitionBytes.Length];
        if (partitions.Any(partition => partition.SubpartitionBytes.Length != merged.Length))
        {
            throw new ArgumentException("only all ResultPartitionBytes with the same length can be merged");
        }

        foreach (ResultPartitionBytes partition in partitions)
        {
            for (int i = 0; i < merged.Length; i++)
            {
                merged[i] += partition.SubpartitionBytes[i];
            }
        }

        return new ResultPartitionBytes(merged);
    }
}
