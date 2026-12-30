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

namespace FlinkNet.Runtime.State;

/// <summary>Collection of common state snapshot transformers and their factories.</summary>
public static class StateSnapshotTransformers
{
    /// <summary>
    /// General implementation of list state transformer.
    ///
    /// <para>This transformer wraps a transformer per-entry and transforms the whole list state. If the
    /// wrapped per entry transformer is <see cref="ICollectionStateSnapshotTransformer{T}"/>, it respects its
    /// <see cref="TransformStrategy"/>.</para>
    /// </summary>
    public sealed class ListStateSnapshotTransformer<T>(IStateSnapshotTransformer<T> entryValueTransformer)
        : IStateSnapshotTransformer<IList<T>>
    {
        private readonly bool _stopOnFirstIncluded =
            entryValueTransformer is ICollectionStateSnapshotTransformer<T>
            {
                FilterStrategy: TransformStrategy.StopOnFirstIncluded,
            };

        public bool FilterOrTransform(ref IList<T> list)
        {
            // null as long as nothing has changed
            List<T>? transformedList = null;
            for (int i = 0; i < list.Count; i++)
            {
                T entry = list[i];
                T transformedEntry = entry;
                bool included = entryValueTransformer.FilterOrTransform(ref transformedEntry);
                if (included && _stopOnFirstIncluded)
                {
                    list = i == 0 ? list : list.Skip(i).ToList();
                    return true;
                }
                if (transformedList is null
                    && !(included && EqualityComparer<T>.Default.Equals(entry, transformedEntry)))
                {
                    transformedList = list.Take(i).ToList();
                }
                if (included)
                {
                    transformedList?.Add(transformedEntry);
                }
            }
            list = transformedList ?? list;
            return list.Count > 0;
        }
    }

    public sealed class ListStateSnapshotTransformFactory<T>(
        IStateSnapshotTransformFactory<T> originalSnapshotTransformFactory)
        : IStateSnapshotTransformFactory<IList<T>>
    {
        public IStateSnapshotTransformer<IList<T>> CreateForDeserializedState() =>
            new ListStateSnapshotTransformer<T>(
                originalSnapshotTransformFactory.CreateForDeserializedState());
    }

    /// <summary>
    /// General implementation of map state transformer.
    ///
    /// <para>This transformer wraps a transformer per-entry and transforms the whole map state.</para>
    /// </summary>
    public sealed class MapStateSnapshotTransformer<TKey, TValue>(
        IStateSnapshotTransformer<TValue> entryValueTransformer)
        : IStateSnapshotTransformer<IDictionary<TKey, TValue>>
        where TKey : notnull
    {
        public bool FilterOrTransform(ref IDictionary<TKey, TValue> map)
        {
            // null as long as nothing has changed
            Dictionary<TKey, TValue>? transformedMap = null;
            int numUnchanged = 0;
            foreach ((TKey key, TValue value) in map)
            {
                TValue transformedValue = value;
                bool included = entryValueTransformer.FilterOrTransform(ref transformedValue);
                if (transformedMap is null)
                {
                    if (included && EqualityComparer<TValue>.Default.Equals(value, transformedValue))
                    {
                        numUnchanged++;
                        continue;
                    }
                    transformedMap = new Dictionary<TKey, TValue>(map.Take(numUnchanged), GetComparer(map));
                }
                if (included)
                {
                    transformedMap.Add(key, transformedValue);
                }
            }
            if (transformedMap is null)
            {
                return true;
            }
            map = transformedMap;
            return map.Count > 0;
        }

        private static IEqualityComparer<TKey>? GetComparer(IDictionary<TKey, TValue> map) =>
            (map as Dictionary<TKey, TValue>)?.Comparer;
    }

    public sealed class MapStateSnapshotTransformFactory<TKey, TValue>(
        IStateSnapshotTransformFactory<TValue> originalSnapshotTransformFactory)
        : IStateSnapshotTransformFactory<IDictionary<TKey, TValue>>
        where TKey : notnull
    {
        public IStateSnapshotTransformer<IDictionary<TKey, TValue>> CreateForDeserializedState() =>
            new MapStateSnapshotTransformer<TKey, TValue>(
                originalSnapshotTransformFactory.CreateForDeserializedState());
    }
}
