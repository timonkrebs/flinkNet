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
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;
using Tuple = FlinkNet.Api.Tuples.Tuple;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>
/// Tests for <see cref="TypeExtractor"/>.
///
/// <para>PORT NOTE: Java's tests determine most types from a function. Here, the type itself is
/// given.</para>
/// </summary>
public class TypeExtractorTest
{
    [Fact]
    public void TestBasicType()
    {
        AssertTypeInfo(BasicTypeInfo.StringTypeInfo);
        AssertTypeInfo(BasicTypeInfo.BooleanTypeInfo);
        AssertTypeInfo(BasicTypeInfo.ByteTypeInfo);
        AssertTypeInfo(BasicTypeInfo.ShortTypeInfo);
        AssertTypeInfo(BasicTypeInfo.IntTypeInfo);
        AssertTypeInfo(BasicTypeInfo.LongTypeInfo);
        AssertTypeInfo(BasicTypeInfo.FloatTypeInfo);
        AssertTypeInfo(BasicTypeInfo.DoubleTypeInfo);
        AssertTypeInfo(BasicTypeInfo.CharTypeInfo);

        Assert.Equal(BasicTypeInfo.BooleanTypeInfo, TypeExtractor.GetForObject(true));
    }

    [Fact]
    public void TestTupleWithBasicTypes()
    {
        var expected = new TupleTypeInfo<Tuple9<int, long, double, float, bool, string, char, short, sbyte>>(
            BasicTypeInfo.IntTypeInfo,
            BasicTypeInfo.LongTypeInfo,
            BasicTypeInfo.DoubleTypeInfo,
            BasicTypeInfo.FloatTypeInfo,
            BasicTypeInfo.BooleanTypeInfo,
            BasicTypeInfo.StringTypeInfo,
            BasicTypeInfo.CharTypeInfo,
            BasicTypeInfo.ShortTypeInfo,
            BasicTypeInfo.ByteTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(
            expected,
            TypeExtractor.GetForObject(
                new Tuple9<int, long, double, float, bool, string, char, short, sbyte>(
                    1, 1L, 1.0, 1.0F, false, "Hello World", 'w', 1, 1)));
    }

    [Fact]
    public void TestTupleWithTuples()
    {
        var expected = new TupleTypeInfo<Tuple3<Tuple1<string>, Tuple1<int>, Tuple2<long, long>>>(
            new TupleTypeInfo<Tuple1<string>>(BasicTypeInfo.StringTypeInfo),
            new TupleTypeInfo<Tuple1<int>>(BasicTypeInfo.IntTypeInfo),
            new TupleTypeInfo<Tuple2<long, long>>(BasicTypeInfo.LongTypeInfo, BasicTypeInfo.LongTypeInfo));

        AssertTypeInfo(expected);
        Assert.Equal(
            expected,
            TypeExtractor.GetForObject(
                new Tuple3<Tuple1<string>, Tuple1<int>, Tuple2<long, long>>(
                    new Tuple1<string>("hello"), new Tuple1<int>(1), new Tuple2<long, long>(2L, 3L))));
    }

    [Fact]
    public void TestTuple0() => AssertTypeInfo(new TupleTypeInfo<Tuple0>());

    [Fact]
    public void TestSubclassOfTuple()
    {
        var expected = new TupleTypeInfo<CustomTuple>(
            BasicTypeInfo.StringTypeInfo, BasicTypeInfo.IntTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(expected, TypeExtractor.GetForObject(new CustomTuple { MyField1 = "hello" }));
    }

    [Fact]
    public void TestValue()
    {
        AssertTypeInfo(ValueTypeInfo.StringValueTypeInfo);
        AssertTypeInfo(new ValueTypeInfo<CustomValue>());

        Assert.Equal(ValueTypeInfo.StringValueTypeInfo, TypeExtractor.GetForObject(new StringValue("Hello")));
    }

    [Fact]
    public void TestTupleOfValues()
    {
        var expected = new TupleTypeInfo<Tuple2<StringValue, IntValue>>(
            ValueTypeInfo.StringValueTypeInfo, ValueTypeInfo.IntValueTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(
            expected,
            TypeExtractor.GetForObject(
                new Tuple2<StringValue, IntValue>(new StringValue("x"), new IntValue(1))));
    }

    [Fact]
    public void TestGenericsNotInSuperclass() =>
        AssertTypeInfo(
            new TupleTypeInfo<LongKeyValue<string>>(
                BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestChainedGenericsNotInSuperclass() =>
        AssertTypeInfo(
            new TupleTypeInfo<ChainedTwo<int>>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo, BasicTypeInfo.IntTypeInfo));

    [Fact]
    public void TestGenericsInDirectSuperclass() =>
        AssertTypeInfo(
            new TupleTypeInfo<ChainedThree>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestGenericsNotInSuperclassWithNonGenericClassAtEnd() =>
        AssertTypeInfo(
            new TupleTypeInfo<ChainedFour>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.LongTypeInfo, BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestMissingGenerics()
    {
        AssertUnsupported(
            typeof(Tuple2<,>),
            $"type '{typeof(Tuple2<,>)}': Tuple needs to be parameterized by using generics.");
        AssertUnsupported(
            typeof(List<>), $"type '{typeof(List<>)}': Its generic parameters are not specified.");
    }

    [Fact]
    public void TestTupleSupertype() =>
        AssertUnsupported(
            typeof(Tuple1<Tuple>),
            $"type '{typeof(Tuple)}' of field F0 in '{typeof(Tuple1<Tuple>)}': Usage of class Tuple as a"
                + " type is not allowed. Use a concrete subclass (e.g. Tuple1, Tuple2, etc.) instead.");

    [Fact]
    public void TestSameGenericVariable() =>
        AssertTypeInfo(
            new TupleTypeInfo<SameTypeVariable<string>>(
                BasicTypeInfo.StringTypeInfo, BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestNestedTupleGenerics()
    {
        AssertTypeInfo(
            new TupleTypeInfo<Nested<string, int>>(
                BasicTypeInfo.StringTypeInfo,
                new TupleTypeInfo<Tuple2<int, int>>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.IntTypeInfo)));

        var nested = new TupleTypeInfo<Nested<int, bool>>(
            BasicTypeInfo.IntTypeInfo,
            new TupleTypeInfo<Tuple2<bool, bool>>(
                BasicTypeInfo.BooleanTypeInfo, BasicTypeInfo.BooleanTypeInfo));
        AssertTypeInfo(
            new TupleTypeInfo<Nested2<bool>>(
                BasicTypeInfo.BooleanTypeInfo,
                new TupleTypeInfo<Tuple2<Nested<int, bool>, Nested<int, bool>>>(nested, nested)));
    }

    /// <summary>A class that directly extends <see cref="Tuple"/> needs type parameters for the
    /// types of its fields.</summary>
    [Fact]
    public void TestCustomTupleClass()
    {
        AssertTypeInfo(new TupleTypeInfo<OwnTuple<int>>(BasicTypeInfo.IntTypeInfo));

        AssertUnsupported(
            typeof(OwnTupleWithoutGenerics),
            $"type '{typeof(OwnTupleWithoutGenerics)}': Tuple needs to be parameterized by using generics.");
        AssertUnsupported(
            typeof(OwnTupleWithOtherField<int>),
            $"type '{typeof(OwnTupleWithOtherField<int>)}': The field at position 0 is of type"
                + " System.String, but its type information is for System.Int32.");
    }

    /// <summary>The types of a tuple's fields are known, even if the values are null.</summary>
    [Fact]
    public void TestNullableFields()
    {
        var expected = new TupleTypeInfo<Tuple2<int?, string>>(
            BasicTypeInfo.IntTypeInfo, BasicTypeInfo.StringTypeInfo);

        AssertTypeInfo(expected);
        Assert.Equal(expected, TypeExtractor.GetForObject(new Tuple2<int?, string>()));
        AssertUnsupported(
            typeof(int?),
            $"type '{typeof(int?)}': Only a field of a tuple can be nullable. Use 'System.Int32' instead.");
    }

    /// <summary>The extracted type information can create serializers and comparators, also for
    /// nested tuples.</summary>
    [Fact]
    public void TestSerializerAndComparator()
    {
        var config = new ExecutionConfig();
        var typeInfo = Assert.IsType<TupleTypeInfo<Tuple2<int?, Nested<string, long>>>>(
            TypeInformation.Of<Tuple2<int?, Nested<string, long>>>());
        TypeSerializer<Tuple2<int?, Nested<string, long>>> serializer =
            typeInfo.CreateSerializer(config.SerializerConfig);
        TypeComparator<Tuple2<int?, Nested<string, long>>> comparator =
            typeInfo.CreateComparator([typeInfo.GetFlatFields("f1.f1.f0")[0].Position], [true], 0, config);

        var output = new DataOutputSerializer(64);
        var first = new Tuple2<int?, Nested<string, long>>(2, new() { F0 = "x", F1 = new(5, 6) });
        serializer.Serialize(first, output);
        Tuple2<int?, Nested<string, long>> copy =
            serializer.Deserialize(new DataInputDeserializer(output.GetCopyOfBuffer()));

        Assert.Equal(first, copy);
        Assert.IsType<Nested<string, long>>(copy.F1);
        copy.F1!.F1!.F0 = 7;
        Assert.True(comparator.Compare(first, copy) < 0);
    }

    // --------------------------------------------------------------------------------------------
    //  Types without type information
    // --------------------------------------------------------------------------------------------

    /// <summary>Java uses Kryo for most of these types. Some of them have type information in Java
    /// that is not ported yet.</summary>
    [Fact]
    public void TestUnsupportedTypes()
    {
        Type[] types =
        [
            typeof(object), typeof(ITestable), typeof(AbstractClass), typeof(PlainClass), typeof(int[]),
            typeof(DayOfWeek), typeof(List<int>), typeof(DateTime), typeof(byte), typeof((int, int)),
        ];
        foreach (Type type in types)
        {
            AssertUnsupported(
                type,
                $"type '{type}': Only basic types such as int and string, IValue types, tuples such as"
                    + " Tuple2, and types with a TypeInfoFactory are supported.");
        }
    }

    [Fact]
    public void TestUnsupportedTypeOfNestedField() =>
        AssertUnsupported(
            typeof(Tuple2<int, Tuple2<Tuple1<PlainClass>, int>>),
            $"type '{typeof(PlainClass)}' of field F1.F0.F0 in"
                + $" '{typeof(Tuple2<int, Tuple2<Tuple1<PlainClass>, int>>)}': ");

    /// <summary>Java already fails with a <c>StackOverflowError</c>, which would end the process in
    /// .NET.</summary>
    [Fact]
    public void TestRecursiveTypes()
    {
        AssertUnsupported(
            typeof(Node),
            $"type '{typeof(Node)}' of field F1 in '{typeof(Node)}': The type contains itself.");
        AssertUnsupported(
            typeof(Tuple1<Tuple1<Node>>),
            $"type '{typeof(Node)}' of field F0.F0.F1 in '{typeof(Tuple1<Tuple1<Node>>)}': ");
        AssertUnsupported(
            typeof(Parent),
            $"type '{typeof(Parent)}' of field F0.F0 in '{typeof(Parent)}': The type contains itself.");
    }

    /// <summary>Java creates the type information, but its serializer cannot create objects.</summary>
    [Fact]
    public void TestTypesThatCannotBeInstantiated()
    {
        Type[] types =
        [
            typeof(IValue), typeof(AbstractValue), typeof(StructValue), typeof(ValueWithoutConstructor),
            typeof(AbstractTuple), typeof(TupleWithoutConstructor),
        ];
        foreach (Type type in types)
        {
            AssertUnsupported(
                type,
                $"type '{type}': The type has to be a class with a public parameterless constructor, and"
                    + " it must not be abstract.");
        }
    }

    [Fact]
    public void TestTupleWithAdditionalMembers()
    {
        AssertUnsupported(
            typeof(TupleWithField),
            $"type '{typeof(TupleWithField)}': The class adds 'Extra' to the fields of the tuple, and its"
                + " value would get lost.");
        AssertUnsupported(typeof(TupleWithProperty), "The class adds 'Extra' to the fields of the tuple");
        AssertUnsupported(
            typeof(TupleWithReadOnlyProperty), "The class adds 'Extra' to the fields of the tuple");
        AssertUnsupported(typeof(TupleWithHiddenField), "The class adds 'F0' to the fields of the tuple");
        AssertUnsupported(typeof(TupleWithHiddenArity), "The class adds 'Arity' to the fields of the tuple");

        // the base class stores the value
        AssertUnsupported(
            typeof(TupleWithHiddenProperty), "The class adds 'Extra' to the fields of the tuple");
        AssertUnsupported(
            typeof(TupleWithOverriddenProperty), "The class adds 'Extra' to the fields of the tuple");

        // the data of these members is that of the fields, or not meant to be serialized
        AssertTypeInfo(new TupleTypeInfo<TupleWithOtherMembers>(BasicTypeInfo.IntTypeInfo));
    }

    [Fact]
    public void TestNull()
    {
        Assert.Throws<ArgumentNullException>(() => TypeExtractor.CreateTypeInfo(null!));
        Assert.Throws<ArgumentNullException>(() => TypeExtractor.GetForObject(null!));
    }

    // --------------------------------------------------------------------------------------------

    private static void AssertTypeInfo<T>(TypeInformation<T> expected)
    {
        Assert.Equal(expected, TypeInformation.Of<T>());
        Assert.Equal(expected, TypeExtractor.CreateTypeInfo<T>());
        Assert.Equal(expected, TypeExtractor.CreateTypeInfo(typeof(T)));
    }

    private static void AssertUnsupported(Type type, string expectedMessage)
    {
        var exception = Assert.Throws<InvalidTypesException>(() => TypeExtractor.CreateTypeInfo(type));
        Assert.StartsWith("Cannot create type information for type ", exception.Message);
        Assert.Contains(expectedMessage, exception.Message);
    }

    private sealed class CustomTuple : Tuple2<string, int>
    {
        public string? MyField1
        {
            get => F0;
            set => F0 = value;
        }

        public int MyField2 => F1;
    }

    private class LongKeyValue<V> : Tuple2<long, V>;

    private class ChainedOne<X, Y> : Tuple3<X, long, Y>;

    private class ChainedTwo<V> : ChainedOne<string, V>;

    private class ChainedThree : ChainedTwo<string>;

    private class ChainedFour : ChainedThree;

    private class SameTypeVariable<X> : Tuple2<X, X>;

    private class Nested<V, T> : Tuple2<V, Tuple2<T, T>>;

    private class Nested2<T> : Nested<T, Nested<int, T>>;

    private class OwnTuple<T> : Tuple
    {
        public T? F0 = default;

        public override int Arity { get; } = 1;

        public override TField? GetField<TField>(int pos)
            where TField : default => throw new NotSupportedException();

        public override void SetField<TField>(TField? value, int pos)
            where TField : default => throw new NotSupportedException();

        public override Tuple Copy() => throw new NotSupportedException();
    }

    private sealed class OwnTupleWithoutGenerics : Tuple
    {
        public int F0 = 0;

        public override int Arity => 1;

        public override T? GetField<T>(int pos)
            where T : default => throw new NotSupportedException();

        public override void SetField<T>(T? value, int pos)
            where T : default => throw new NotSupportedException();

        public override Tuple Copy() => throw new NotSupportedException();
    }

    private sealed class OwnTupleWithOtherField<T> : Tuple
    {
        public string F0 = "";

        public override int Arity => 1;

        public override TField? GetField<TField>(int pos)
            where TField : default => throw new NotSupportedException();

        public override void SetField<TField>(TField? value, int pos)
            where TField : default => throw new NotSupportedException();

        public override Tuple Copy() => throw new NotSupportedException();
    }

    private sealed class Node : Tuple2<int, Node>;

    private sealed class Parent : Tuple1<Child>;

    private sealed class Child : Tuple1<Parent>;

    private class CustomValue : IValue
    {
        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    private abstract class AbstractValue : CustomValue
    {
        public AbstractValue()
        {
        }
    }

    private sealed class ValueWithoutConstructor : CustomValue
    {
        private ValueWithoutConstructor()
        {
        }
    }

    private struct StructValue : IValue
    {
        public StructValue()
        {
        }

        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    private interface ITestable;

    private abstract class AbstractClass;

    private sealed class PlainClass
    {
        public int X { get; set; }
    }

    private abstract class AbstractTuple : Tuple1<int>;

    private sealed class TupleWithoutConstructor : Tuple1<int>
    {
        private TupleWithoutConstructor()
        {
        }
    }

    private sealed class TupleWithField : Tuple1<int>
    {
        public string? Extra = "";
    }

    private class TupleWithProperty : Tuple1<int>
    {
        public virtual string? Extra { get; set; }
    }

    private sealed class TupleWithHiddenProperty : TupleWithProperty
    {
        public new string? Extra => base.Extra;
    }

    private sealed class TupleWithOverriddenProperty : TupleWithProperty
    {
        public override string? Extra
        {
            get => base.Extra;
            set => base.Extra = value;
        }
    }

    private sealed class TupleWithReadOnlyProperty : Tuple1<int>
    {
        public string Extra { get; } = "";
    }

    private sealed class TupleWithHiddenField : Tuple1<int>
    {
        public new string F0 = "";
    }

    private sealed class TupleWithHiddenArity : Tuple1<int>
    {
        public new string? Arity { get; set; }
    }

    private sealed class TupleWithOtherMembers : Tuple1<int>
    {
        public static readonly string Constant = "";

        [NonSerialized]
        public string TransientField = "";

        private string _privateField = "";

        [field: NonSerialized]
        public string TransientProperty { get; set; } = "";

        public int Alias
        {
            get => F0;
            set => F0 = value;
        }

        internal string InternalProperty { get; set; } = "";

        public string GetPrivateField() => _privateField;

        public void SetPrivateField(string value) => _privateField = value;
    }
}
