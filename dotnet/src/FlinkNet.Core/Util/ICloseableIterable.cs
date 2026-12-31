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

namespace FlinkNet.Util;

/// <summary>This interface represents an iterable that is also closeable.</summary>
/// <typeparam name="T">type of the iterated objects.</typeparam>
public interface ICloseableIterable<out T> : IEnumerable<T>, IDisposable;

/// <summary>Creates <see cref="ICloseableIterable{T}"/>s.</summary>
public static class CloseableIterable
{
    /// <summary>Returns an empty iterable.</summary>
    public static ICloseableIterable<T> Empty<T>() => EmptyIterable<T>.Instance;

    private sealed class EmptyIterable<T> : ICloseableIterable<T>
    {
        internal static readonly EmptyIterable<T> Instance = new();

        public IEnumerator<T> GetEnumerator() => Enumerable.Empty<T>().GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        public void Dispose()
        {
        }
    }
}
