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

using System.Collections;
using FlinkNet.Annotations;

namespace FlinkNet.Util;

/// <summary>
/// Creates iterators whose elements have to be closed if nobody consumes them.
///
/// <para>PORT NOTE: Java has the interface <c>CloseableIterator</c> for this. In .NET, every
/// <see cref="IEnumerator{T}"/> can be disposed. An element is consumed as soon as
/// <see cref="IEnumerator.MoveNext"/> has reached it.</para>
/// </summary>
[PublicEvolving]
public static class CloseableIterators
{
    public static IEnumerator<T> Empty<T>() => Enumerable.Empty<T>().GetEnumerator();

    public static IEnumerator<T> OfElement<T>(T element, Action<T> closeIfNotConsumed) =>
        FromList([element], closeIfNotConsumed);

    public static IEnumerator<T> OfElements<T>(Action<T> closeNotConsumed, params T[] elements) =>
        FromList(elements, closeNotConsumed);

    public static IEnumerator<T> FromList<T>(IEnumerable<T> list, Action<T> closeNotConsumed) =>
        new ListIterator<T>(list, closeNotConsumed);

    /// <summary>Returns the elements of all iterators, one after the other. Disposing the result disposes all
    /// iterators.</summary>
    public static IEnumerator<T> Flatten<T>(params IEnumerator<T>[] iterators) =>
        new FlattenedIterator<T>(iterators);

    private sealed class ListIterator<T>(IEnumerable<T> list, Action<T> closeNotConsumed) : IEnumerator<T>
    {
        private readonly Queue<T> _notConsumed = new(list);

        public T Current { get; private set; } = default!;

        object? IEnumerator.Current => Current;

        public bool MoveNext()
        {
            if (!_notConsumed.TryDequeue(out T? next))
            {
                return false;
            }

            Current = next;
            return true;
        }

        public void Reset() => throw new NotSupportedException();

        public void Dispose()
        {
            T[] notConsumed = [.. _notConsumed];
            _notConsumed.Clear();
            IOUtils.RunAll(notConsumed.Select(element => (Action)(() => closeNotConsumed(element))));
        }
    }

    private sealed class FlattenedIterator<T>(IEnumerator<T>[] iterators) : IEnumerator<T>
    {
        private int _index;

        public T Current => iterators[_index].Current;

        object? IEnumerator.Current => Current;

        public bool MoveNext()
        {
            while (_index < iterators.Length)
            {
                if (iterators[_index].MoveNext())
                {
                    return true;
                }
                _index++;
            }

            return false;
        }

        public void Reset() => throw new NotSupportedException();

        public void Dispose() => IOUtils.CloseAll(iterators);
    }
}
