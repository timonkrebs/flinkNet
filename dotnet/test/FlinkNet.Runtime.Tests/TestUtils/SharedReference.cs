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

using System.Collections.Concurrent;

namespace FlinkNet.Tests.TestUtils;

/// <summary>
/// Refers to an object that the copies of a function or of an operator share with a test. Every other object
/// is copied, too.
///
/// <para>Port of Java's <c>SharedReference</c> and <c>SharedObjectsExtension</c>.</para>
/// </summary>
/// <typeparam name="T">The type of the object.</typeparam>
public sealed class SharedReference<T>
    where T : class
{
    private static readonly ConcurrentDictionary<Guid, T> Objects = [];

    private readonly Guid _id = Guid.NewGuid();

    public SharedReference(T value) => Objects[_id] = value;

    public T Value => Objects[_id];
}
