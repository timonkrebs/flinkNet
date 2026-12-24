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

namespace FlinkNet.Api.Common.Functions;

/// <summary>Function to implement a custom partition assignment for keys.</summary>
/// <typeparam name="TKey">The type of the key to be partitioned.</typeparam>
[Public]
public interface IPartitioner<TKey> : IFunction
{
    /// <summary>Computes the partition for the given key.</summary>
    /// <param name="key">The key.</param>
    /// <param name="numPartitions">The number of partitions to partition into.</param>
    /// <returns>The partition index.</returns>
    int Partition(TKey key, int numPartitions);
}
