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

/// <summary>
/// Transformer of state values which are included or skipped in the snapshot.
///
/// <para>This transformer can be applied to state values to decide which entries should be included into the
/// snapshot. The included entries can be optionally modified before.</para>
///
/// <para>Unless specified differently, the transformer should be applied per entry for collection types of
/// state, like list or map.</para>
/// </summary>
/// <typeparam name="T">type of state</typeparam>
public interface IStateSnapshotTransformer<T>
{
    /// <summary>
    /// Transform or filter out state values which are included or skipped in the snapshot.
    ///
    /// <para>PORT NOTE: Java returns the value for the snapshot, or null if it is not included.</para>
    /// </summary>
    /// <param name="value">non-serialized form of value. The transformer can replace it for the snapshot, but
    /// not change the object itself, since the state still uses it.</param>
    /// <returns>whether the snapshot includes the value</returns>
    bool FilterOrTransform(ref T value);
}

/// <summary>Collection state specific transformer which says how to transform entries of the
/// collection.</summary>
/// <typeparam name="T">type of the entries</typeparam>
public interface ICollectionStateSnapshotTransformer<T> : IStateSnapshotTransformer<T>
{
    /// <summary>How to transform the entries of the collection.</summary>
    TransformStrategy FilterStrategy => TransformStrategy.TransformAll;
}

/// <summary>How an <see cref="ICollectionStateSnapshotTransformer{T}"/> transforms the entries of a
/// collection.</summary>
public enum TransformStrategy
{
    /// <summary>Transform all entries.</summary>
    TransformAll,

    /// <summary>
    /// Skip first null entries.
    ///
    /// <para>While traversing collection entries, as optimisation, stops transforming if encounters first
    /// non-null included entry and returns it plus the rest untouched.</para>
    /// </summary>
    StopOnFirstIncluded,
}

/// <summary>Any <see cref="IStateSnapshotTransformFactory{T}"/>.</summary>
public interface IStateSnapshotTransformFactory
{
}

/// <summary>
/// This factory creates state transformers depending on the form of values to transform.
///
/// <para>PORT NOTE: where Java passes a factory that creates no transformer (<c>noTransform</c>), the port
/// passes null. The method <c>createForSerializedState</c> follows with the first state backend that keeps
/// serialized values.</para>
/// </summary>
/// <typeparam name="T">type of state, or of the entries of a list or map</typeparam>
public interface IStateSnapshotTransformFactory<T> : IStateSnapshotTransformFactory
{
    /// <summary>Creates a transformer for values that are not serialized.</summary>
    IStateSnapshotTransformer<T> CreateForDeserializedState();
}
