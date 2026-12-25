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
/// An <see cref="ISourceReader{T, TSplit}"/> that returns the values of an iterator, supplied via an
/// <see cref="IIteratorSourceSplit{TElement, TIterator}"/>.
///
/// <para>The split is also responsible for taking the current iterator and turning it back into a split for
/// checkpointing.</para>
/// </summary>
/// <typeparam name="TElement">The type of events returned by the reader.</typeparam>
/// <typeparam name="TIterator">The type of the iterator that produces the events. This type exists to make
/// the conversion between iterator and split type safe.</typeparam>
/// <typeparam name="TSplit">The concrete type of the split that creates and converts the iterator that
/// produces this reader's elements.</typeparam>
[Public]
public class IteratorSourceReader<TElement, TIterator, TSplit>(ISourceReaderContext context)
    : IteratorSourceReaderBase<TElement, TElement, TIterator, TSplit>(context)
    where TIterator : class, IEnumerator<TElement>
    where TSplit : IIteratorSourceSplit<TElement, TIterator>
{
    /// <inheritdoc/>
    protected override TElement Convert(TElement value) => value;
}
