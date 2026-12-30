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

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>
/// State snapshot filter of expired values with TTL.
///
/// <para>PORT NOTE: Java's version for serialized values follows with the first state backend that keeps such
/// values.</para>
/// </summary>
/// <param name="ttlTimeProvider">The current time.</param>
/// <param name="ttl">The time to live in milliseconds.</param>
/// <typeparam name="T">Type of the user value of state with TTL</typeparam>
internal sealed class TtlStateSnapshotTransformer<T>(ITtlTimeProvider ttlTimeProvider, long ttl)
    : ICollectionStateSnapshotTransformer<TtlValue<T>>
{
    public TransformStrategy FilterStrategy => TransformStrategy.StopOnFirstIncluded;

    public bool FilterOrTransform(ref TtlValue<T> value) =>
        !TtlUtils.IsExpired(value.LastAccessTimestamp, ttl, ttlTimeProvider.CurrentTimestamp);

    public sealed class Factory(ITtlTimeProvider ttlTimeProvider, long ttl)
        : IStateSnapshotTransformFactory<TtlValue<T>>
    {
        public IStateSnapshotTransformer<TtlValue<T>> CreateForDeserializedState() =>
            new TtlStateSnapshotTransformer<T>(ttlTimeProvider, ttl);
    }
}
