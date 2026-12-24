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

using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="TupleTypeInfo{T}"/>.</summary>
public class TupleTypeInfoTest : TypeInformationTestBase
{
    private static readonly TupleTypeInfo<Tuple2<int, string>> IntString =
        new(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);

    private readonly ExecutionConfig _config = new();

    protected override TypeInformation[] GetTestData() =>
    [
        IntString,
        new TupleTypeInfo<Tuple2<int, bool>>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.BooleanTypeInfo),
        new TupleTypeInfo<Tuple2<int?, string>>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo),
        new TupleTypeInfo<Tuple2<object, string>>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo),
        new TupleTypeInfo<Tuple2<object, string>>(BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo),
        new TupleTypeInfo<NamedPair>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo),
        new TupleTypeInfo<Tuple1<Tuple2<int, string>>>(IntString),
    ];

    [Fact]
    public void TestTupleTypeInfoSymmetricEqualityRelation()
    {
        var tupleTypeInfo = new TupleTypeInfo<Tuple1<int>>(BasicTypeInfo.IntTypeInfo);
        var otherTupleTypeInfo = new OtherTupleTypeInfo(BasicTypeInfo.IntTypeInfo);

        Assert.False(tupleTypeInfo.Equals(otherTupleTypeInfo));
        Assert.False(otherTupleTypeInfo.Equals(tupleTypeInfo));
        Assert.True(otherTupleTypeInfo.Equals(new OtherTupleTypeInfo(BasicTypeInfo.IntTypeInfo)));
        Assert.False(otherTupleTypeInfo.CanEqual(BasicTypeInfo.IntTypeInfo));
    }

    [Fact]
    public void TestProperties()
    {
        var info = new TupleTypeInfo<Tuple3<long, Tuple2<int, string>, IntValue>>(
            BasicTypeInfo.LongTypeInfo, IntString, ValueTypeInfo.IntValueTypeInfo);

        Assert.True(info.IsTupleType);
        Assert.False(info.IsBasicType);
        Assert.True(info.HasDeterministicFieldOrder);
        Assert.Equal(typeof(Tuple3<long, Tuple2<int, string>, IntValue>), info.TypeClass);
        Assert.Equal(3, info.Arity);
        Assert.Equal(4, info.TotalFields);
        Assert.Equal<TypeInformation>(
            [BasicTypeInfo.LongTypeInfo, IntString, ValueTypeInfo.IntValueTypeInfo], info.FieldTypes);
        Assert.Equal("Tuple3<Int64, Tuple2<Int32, String>, ValueType<IntValue>>", info.ToString());

        Assert.Equal(new[] { "f0", "f1", "f2" }, info.GetFieldNames());
        Assert.Equal(2, info.GetFieldIndex("f2"));
        Assert.Equal(-1, info.GetFieldIndex("f3"));
        Assert.True(info.HasField("f0"));
        Assert.False(info.HasField("0"));

        IReadOnlyDictionary<string, TypeInformation?> parameters = info.GetGenericParameters();
        Assert.Equal(3, parameters.Count);
        Assert.Equal(BasicTypeInfo.LongTypeInfo, parameters["T0"]);
        Assert.Equal(IntString, parameters["T1"]);
        Assert.Equal(ValueTypeInfo.IntValueTypeInfo, parameters["T2"]);
        Assert.Empty(BasicTypeInfo.LongTypeInfo.GetGenericParameters());
    }

    [Fact]
    public void TestEqualsComparesTheFieldTypes()
    {
        var info = new TupleTypeInfo<Tuple2<int, string>>(
            BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);
        Assert.NotSame(IntString, info);
        Assert.Equal(IntString, info);
        Assert.Equal(IntString.GetHashCode(), info.GetHashCode());
    }

    [Fact]
    public void TestLaterChangesOfTheGivenArrayDoNotMatter()
    {
        TypeInformation[] types = [BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo];
        var info = new TupleTypeInfo<Tuple2<int, string>>(types);
        types[0] = BasicTypeInfo.LongTypeInfo;
        Assert.Equal(IntString, info);
    }

    [Fact]
    public void TestIsKeyType()
    {
        Assert.True(IntString.IsKeyType);
        Assert.True(IntString.IsSortKeyType);

        // NotComparable cannot be a key, neither can a tuple that contains it
        var info = new TupleTypeInfo<Tuple2<int, Tuple1<NotComparable>>>(
            BasicTypeInfo.IntTypeInfo,
            new TupleTypeInfo<Tuple1<NotComparable>>(new ValueTypeInfo<NotComparable>()));
        Assert.False(info.IsKeyType);
        Assert.False(info.IsSortKeyType);
    }

    [Fact]
    public void TestFieldTypesHaveToMatchTheTuple()
    {
        AssertMismatch(
            "Tuple arity (2) does not match the number of field types (1).",
            () => new TupleTypeInfo<Tuple2<int, string>>(BasicTypeInfo.IntTypeInfo));
        AssertMismatch(
            "Tuple arity (0) does not match the number of field types (1).",
            () => new TupleTypeInfo<Tuple0>(BasicTypeInfo.IntTypeInfo));
        AssertMismatch(
            "The field at position 1 is of type System.String, but its type information is for "
                + "System.Int64.",
            () => new TupleTypeInfo<Tuple2<int, string>>(
                BasicTypeInfo.IntTypeInfo, BasicTypeInfo.LongTypeInfo));
        // .NET converts an int to a long, but a tuple does not
        AssertMismatch(
            "The field at position 0 is of type System.Int64, but its type information is for "
                + "System.Int32.",
            () => new TupleTypeInfo<Tuple1<long>>(BasicTypeInfo.IntTypeInfo));
        AssertMismatch(
            $"The field at position 0 is of type {typeof(List<int>)}, but its type information is for "
                + $"{typeof(ISet<int>)}.",
            () => new TupleTypeInfo<Tuple1<List<int>>>(new SetTypeInfo<int>()));
        Assert.Throws<ArgumentNullException>(
            () => new TupleTypeInfo<Tuple2<int, string>>(BasicTypeInfo.IntTypeInfo, null!));

        static void AssertMismatch(string message, Func<object> createTypeInfo) =>
            Assert.Equal(message, Assert.Throws<ArgumentException>(createTypeInfo).Message);
    }

    /// <summary>The type information of a list is for <c>IList&lt;T&gt;</c>, as <c>List</c> is an interface
    /// in Java. A field does not have to be of this type.</summary>
    [Fact]
    public void TestTypeInformationOfInterfaces()
    {
        var info = new TupleTypeInfo<Tuple3<List<int>, IReadOnlyDictionary<int, string>, HashSet<int>>>(
            new ListTypeInfo<int>(), new MapTypeInfo<int, string>(), new SetTypeInfo<int>());
        TypeSerializer<Tuple3<List<int>, IReadOnlyDictionary<int, string>, HashSet<int>>> serializer =
            info.CreateSerializer(_config.SerializerConfig);

        var output = new DataOutputSerializer(64);
        serializer.Serialize(new([1], new Dictionary<int, string> { [2] = "a" }, [3]), output);
        Tuple3<List<int>, IReadOnlyDictionary<int, string>, HashSet<int>> copy =
            serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer()));

        Assert.Equal([1], copy.F0!);
        Assert.Equal("a", Assert.Single(copy.F1!).Value);
        Assert.Equal([3], copy.F2!);
    }

    [Fact]
    public void TestCreateSerializer()
    {
        var info = new TupleTypeInfo<Tuple2<Tuple2<int, string>, long>>(
            IntString, BasicTypeInfo.LongTypeInfo);
        TupleSerializer<Tuple2<Tuple2<int, string>, long>> serializer =
            info.CreateSerializer(_config.SerializerConfig);

        var output = new DataOutputSerializer(64);
        serializer.Serialize(new(new(1, "a"), 2), output);
        Assert.Equal(
            [0, 0, 0, 1, 2, (byte)'a', 0, 0, 0, 0, 0, 0, 0, 2], output.GetCopyOfBuffer());
        Assert.Equal(
            new Tuple2<Tuple2<int, string>, long>(new(1, "a"), 2),
            serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer())));

        // the serializer does not depend on the type information being the generic one
        TypeInformation untyped = info;
        Assert.Equal(serializer, untyped.CreateSerializer(_config.SerializerConfig));
    }

    /// <summary>In Java, the fields of a tuple can always be null, but not when it is
    /// serialized.</summary>
    [Fact]
    public void TestNullableField()
    {
        var info = new TupleTypeInfo<Tuple2<int?, string>>(
            BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);
        TupleSerializer<Tuple2<int?, string>> serializer =
            info.CreateSerializer(_config.SerializerConfig);
        TypeComparator<Tuple2<int?, string>> comparator = info.CreateComparator([0], [true], 0, _config);

        var output = new DataOutputSerializer(64);
        serializer.Serialize(new(7, "a"), output);
        Assert.Equal(
            new Tuple2<int?, string>(7, "a"),
            serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer())));
        Assert.True(comparator.Compare(new(7, "a"), new(8, "a")) < 0);

        var withNull = new Tuple2<int?, string>(null, "a");
        Assert.Equal(withNull, serializer.Copy(withNull));
        Assert.Throws<NullFieldException>(() => serializer.Serialize(withNull, output));
        Assert.Throws<NullKeyFieldException>(() => comparator.Hash(withNull));
    }

    /// <summary>A subclass of a tuple keeps its class.</summary>
    [Fact]
    public void TestSubclassOfTuple()
    {
        var info = new TupleTypeInfo<NamedPair>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);
        TupleSerializer<NamedPair> serializer = info.CreateSerializer(_config.SerializerConfig);
        var pair = new NamedPair { F0 = 1, F1 = "a" };

        Assert.IsType<NamedPair>(serializer.Copy(pair));
        Assert.Equal(0, info.CreateComparator([1, 0], [true, true], 0, _config).Compare(pair, pair));
    }

    [Fact]
    public void TestTuple0()
    {
        var info = new TupleTypeInfo<Tuple0>();
        Assert.Equal(0, info.Arity);
        Assert.Equal(0, info.TotalFields);
        Assert.Equal("Tuple0", info.ToString());
        Assert.Empty(info.GetFlatFields("*"));
        Assert.Same(Tuple0Serializer.Instance, info.CreateSerializer(_config.SerializerConfig));
    }

    [Fact]
    public void TestGetBasicTupleTypeInfo()
    {
        Assert.Equal(IntString, TupleTypeInfo.GetBasicTupleTypeInfo<Tuple2<int, string>>());
        Assert.Equal(
            new TupleTypeInfo<Tuple1<int?>>(BasicTypeInfo.IntTypeInfo),
            TupleTypeInfo.GetBasicTupleTypeInfo<Tuple1<int?>>());

        var e = Assert.Throws<ArgumentException>(
            () => TupleTypeInfo.GetBasicTupleTypeInfo<Tuple2<int, IntValue>>());
        Assert.Equal("Type at position 1 is not a basic type.", e.Message);
    }

    [Fact]
    public void TestGetBasicAndBasicValueTupleTypeInfo()
    {
        Assert.Equal(
            new TupleTypeInfo<Tuple3<int, IntValue, StringValue>>(
                BasicTypeInfo.IntTypeInfo, ValueTypeInfo.IntValueTypeInfo, ValueTypeInfo.StringValueTypeInfo),
            TupleTypeInfo.GetBasicAndBasicValueTupleTypeInfo<Tuple3<int, IntValue, StringValue>>());

        var e = Assert.Throws<ArgumentException>(
            () => TupleTypeInfo.GetBasicAndBasicValueTupleTypeInfo<Tuple2<IntValue, NotComparable>>());
        Assert.Equal("Type at position 1 is not a basic or value type.", e.Message);
    }

    public class NamedPair : Tuple2<int, string>
    {
    }

    public sealed class NotComparable : IValue
    {
        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    private sealed class OtherTupleTypeInfo(params TypeInformation[] types)
        : TupleTypeInfoBase<Tuple1<int>>(types)
    {
        public override TypeSerializer<Tuple1<int>> CreateSerializer(ISerializerConfig config) =>
            throw new NotSupportedException();

        protected override ITypeComparatorBuilder CreateTypeComparatorBuilder() =>
            throw new NotSupportedException();

        public override string[] GetFieldNames() => [];

        public override int GetFieldIndex(string fieldName) => 0;
    }
}
