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

using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;
using static FlinkNet.Tests.Api.TypeUtils.Runtime.GenericTestObjects;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>
/// Tests the <see cref="GenericArraySerializer{C}"/> with classes with collections and with other
/// classes.
///
/// <para>PORT NOTE: the counterpart of Java's <c>AbstractGenericArraySerializerTest</c>. There, Kryo
/// serializes the elements.</para>
/// </summary>
public abstract class PojoGenericArraySerializerTestBase<T>(params T[][] instances) : SerializerTestBase<T[]>
    where T : class
{
    protected override TypeSerializer<T[]> CreateSerializer() =>
        Assert.IsType<GenericArraySerializer<T>>(
            TypeInformation.Of<T[]>().CreateSerializer(new SerializerConfigImpl()))!;

    protected override int ExpectedLength => -1;

    protected override T[][] GetTestData() => instances;

    protected override bool DeepEquals(T[] expected, T[] actual) => expected.SequenceEqual(actual);
}

/// <inheritdoc/>
public class PojoSimpleTypesArrayTest() : PojoGenericArraySerializerTestBase<SimpleTypes>(
    [new(), .. CreateSimpleTypes(2)], [.. CreateSimpleTypes(4)]);

/// <inheritdoc/>
public class PojoCompositeObjectArrayTest() : PojoGenericArraySerializerTestBase<ComplexNestedObject1>(
    [new(5626435), new(76923)], [new(-1100)], [new(0), new(44)]);

/// <inheritdoc/>
public class PojoNestedObjectsArrayTest() : PojoGenericArraySerializerTestBase<ComplexNestedObject2>(
    [new(), .. CreateNestedObjects(2)], [], [], [.. CreateNestedObjects(1)], []);

/// <inheritdoc/>
public class PojoBeanStyleObjectsArrayTest() : PojoGenericArraySerializerTestBase<Book>(
    [new(976243875L, "The Serialization Odyssey", 42), new(0L, "Debugging byte streams", 1337)],
    [],
    [],
    [],
    [],
    [
        new(-1L, "Low level interfaces", 0xC0FFEE),
        new(long.MaxValue, "The joy of bits and bytes", 0xDEADBEEF),
        new(long.MinValue, "Winning a prize for creative test strings", 0xBADF00),
        new(-2L, "Distributed Systems", unchecked((long)0xABCDEF0123456789L)),
    ]);

/// <inheritdoc/>
public class PojoWithCollectionArrayTest() : PojoGenericArraySerializerTestBase<BookAuthor>(
    [[new(976243875L, ["A", "B", "C", "D", "E"], "Arno Nym"), new(987654321L, [], "The Saurus")]]);
