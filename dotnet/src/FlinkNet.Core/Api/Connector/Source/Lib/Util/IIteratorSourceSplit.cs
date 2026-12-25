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

namespace FlinkNet.Api.Connector.Source.Lib.Util;

/// <summary>
/// An <see cref="ISourceSplit"/> that represents a sequence of elements captured in an iterator. The split
/// produces the iterator and converts the iterator back to a new split during checkpointing.
/// </summary>
/// <typeparam name="TElement">The type of the elements returned by the iterator.</typeparam>
/// <typeparam name="TIterator">The type of the iterator.</typeparam>
[Public]
public interface IIteratorSourceSplit<TElement, TIterator> : ISourceSplit
    where TIterator : IEnumerator<TElement>
{
    /// <summary>Gets the iterator over the elements of this split. The reader disposes of it at the
    /// end.</summary>
    TIterator GetIterator();

    /// <summary>
    /// Converts an iterator (that may have returned some elements already) back into a source split. The new
    /// split starts after <see cref="IEnumerator{T}.Current"/>, which the reader has already emitted.
    ///
    /// <para>PORT NOTE: this is also called for an iterator that has returned all its elements. An
    /// <see cref="IEnumerator{T}"/> does not know whether there is a next element without moving to it, as
    /// Java's <c>Iterator</c> does.</para>
    /// </summary>
    /// <param name="iterator">An iterator that <see cref="GetIterator"/> has returned.</param>
    /// <returns>A split with the remaining elements, or null if there are none.</returns>
    IIteratorSourceSplit<TElement, TIterator>? GetUpdatedSplitForIterator(TIterator iterator);
}
