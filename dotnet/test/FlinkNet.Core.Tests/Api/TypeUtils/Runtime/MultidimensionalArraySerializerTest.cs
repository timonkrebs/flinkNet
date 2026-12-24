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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Tests.Api.Common.TypeUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A serialization test for multidimensional arrays.</summary>
public abstract class MultidimensionalArraySerializerTestBase<T>(T data) : SerializerTestBase<T>
{
    protected override TypeSerializer<T> CreateSerializer() =>
        TypeExtractor.CreateTypeInfo<T>().CreateSerializer(new SerializerConfigImpl());

    protected override int ExpectedLength => -1;

    protected override T[] GetTestData() => [data];

    protected override bool DeepEquals(T expected, T actual)
    {
        // compares the elements of nested arrays, too
        Xunit.Assert.Equal(expected, actual);
        return true;
    }
}

/// <inheritdoc/>
public class MultidimensionalStringArrayTest() : MultidimensionalArraySerializerTestBase<string?[]?[]>(
    [[null, "b"], ["c", "d"], ["e", "f"], ["g", "h"], null]);

/// <inheritdoc/>
public class MultidimensionalPrimitiveArrayTest() : MultidimensionalArraySerializerTestBase<int[][]>(
    [[12, 1], [48, 42], [23, 80], [484, 849], [987, 4]]);

/// <inheritdoc/>
public class MultidimensionalNullableArrayTest() : MultidimensionalArraySerializerTestBase<int?[]?[]>(
    [[0, 1], null, [null, 42]]);

/// <inheritdoc/>
public class MultidimensionalObjectArrayTest()
    : MultidimensionalArraySerializerTestBase<MultidimensionalObjectArrayTest.MyPojo?[]?[]>(
        [[new(null, 42), new("test2", -1)], [null, null], null])
{
    public record MyPojo(string? Field1, int Field2);
}

/// <inheritdoc/>
public class MultidimensionalGenericObjectArrayTest()
    : MultidimensionalArraySerializerTestBase<
        MultidimensionalGenericObjectArrayTest.MyGenericPojo<string>?[][]>(
        [[new() { Field = [["a", "b"], ["c", "d"]] }, null]])
{
    public class MyGenericPojo<T>
    {
        public T[][]? Field;

        public override bool Equals(object? obj)
        {
            if (obj is not MyGenericPojo<T> other)
            {
                return false;
            }
            Xunit.Assert.Equal(Field, other.Field);
            return true;
        }

        public override int GetHashCode() => 0;
    }
}
