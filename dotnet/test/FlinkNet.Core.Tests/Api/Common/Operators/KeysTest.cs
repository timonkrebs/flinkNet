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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using Xunit;
using static FlinkNet.Tests.Api.Common.Operators.ExpressionKeysTest;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Tests.Api.Common.Operators;

/// <summary>A test for the custom partitioners of <see cref="Keys"/>.</summary>
public class KeysTest
{
    private static Keys CreateKeys(params string[] keyExpressions) =>
        new ExpressionKeys<Order>(keyExpressions, TypeInformation.Of<Order>());

    private static Keys CreateKeys<TKey>(TypeInformation<TKey> keyType) =>
        new SelectorFunctionKeys<Order, TKey>(_ => default!, TypeInformation.Of<Order>(), keyType);

    private static void AssertInvalid<TPartition>(
        string expectedMessage, Keys keys, TypeInformation<TPartition>? typeInfo = null)
    {
        var e = Assert.Throws<InvalidProgramException>(
            () => keys.ValidateCustomPartitioner(new Partitioner<TPartition>(), typeInfo));
        Assert.Equal(expectedMessage, e.Message);
    }

    /// <summary>The type of the first field is <c>int</c>, and that of the second one <c>int?</c>.</summary>
    [Fact]
    public void TestPartitionerForField()
    {
        foreach (Keys keys in new[] { CreateKeys("Id"), CreateKeys("Count") })
        {
            keys.ValidateCustomPartitioner(new Partitioner<int>(), null);
            keys.ValidateCustomPartitioner(new Partitioner<int?>(), null);
            keys.ValidateCustomPartitioner(new Partitioner<int>(), BasicTypeInfo.IntTypeInfo);
            keys.ValidateCustomPartitioner(null, BasicTypeInfo.IntTypeInfo);

            const string message = "The partitioner is incompatible with the key type."
                + " Partitioner type: Int64 , key type: Int32";
            AssertInvalid<long>(message, keys);
            AssertInvalid<long?>(message, keys);
            AssertInvalid(message, keys, BasicTypeInfo.LongTypeInfo);
        }
    }

    /// <summary>The given type information counts, even if the type would have another one.</summary>
    [Fact]
    public void TestGivenTypeOfPartitioner()
    {
        AssertInvalid(
            "The partitioner is incompatible with the key type."
                + " Partitioner type: List<Int32> , key type: Int32",
            CreateKeys("Id"),
            new ListTypeInfo<int>());

        TypeInformation<int?> nullableType = new ListTypeInfo<int?>().ElementTypeInfo;
        CreateKeys("Count").ValidateCustomPartitioner(new Partitioner<int?>(), nullableType);
    }

    /// <summary>The partitioner of a key selector gets the key as it is, and not its only field.</summary>
    [Fact]
    public void TestPartitionerForKeySelector()
    {
        CreateKeys(BasicTypeInfo.IntTypeInfo).ValidateCustomPartitioner(new Partitioner<int>(), null);

        Keys tupleKeys = CreateKeys(TypeInformation.Of<Tuple1<int>>());
        tupleKeys.ValidateCustomPartitioner(new Partitioner<Tuple1<int>>(), null);
        AssertInvalid<int>(
            "The partitioner is incompatible with the key type."
                + " Partitioner type: Int32 , key type: Tuple1<Int32>",
            tupleKeys);
    }

    [Fact]
    public void TestPartitionerForSeveralFields()
    {
        const string message = "Custom partitioners can only be used with keys that have one key field.";

        AssertInvalid<int>(message, CreateKeys("Id", "Count"));
        AssertInvalid<Customer>(message, CreateKeys("Customer"));
        AssertInvalid<int>(message, CreateKeys());
        AssertInvalid<Tuple2<int, int>>(message, CreateKeys(TypeInformation.Of<Tuple2<int, int>>()));
    }

    /// <summary>A partitioner can take keys of a type without type information, such as a base class of
    /// their type.</summary>
    [Fact]
    public void TestPartitionerWithUnknownType()
    {
        CreateKeys("Id").ValidateCustomPartitioner(new Partitioner<object>(), null);
        CreateKeys("Id").ValidateCustomPartitioner(new Partitioner<IComparable>(), null);
        CreateKeys("Id").ValidateCustomPartitioner(new Partitioner<TypeWithInvalidFactory>(), null);
    }

    private sealed class Partitioner<TKey> : IPartitioner<TKey>
    {
        public int Partition(TKey key, int numPartitions) => throw new NotSupportedException();
    }

    [TypeInfo(typeof(FailingFactory))]
    private sealed class TypeWithInvalidFactory
    {
    }

    private sealed class FailingFactory : TypeInfoFactory<TypeWithInvalidFactory>
    {
        public override TypeInformation<TypeWithInvalidFactory> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            throw new NotSupportedException();
    }
}
