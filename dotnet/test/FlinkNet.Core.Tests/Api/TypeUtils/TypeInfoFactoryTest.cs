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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>
/// Tests for extracting <see cref="TypeInformation"/> from types using a
/// <see cref="TypeInfoFactory{T}"/>.
///
/// <para>Registrations are global, so each test registers factories for types of its own.</para>
/// </summary>
public class TypeInfoFactoryTest
{
    [Fact]
    public void TestSimpleType()
    {
        Assert.Equal("IntLike()", Extract<IntLike>());
        Assert.Equal("IntLike()", TypeExtractor.GetForObject(new IntLike()).ToString());
    }

    [Fact]
    public void TestMyEitherGenericType() =>
        Assert.Equal("MyEither`2(A=Boolean, B=String)", Extract<MyEither<bool, string>>());

    [Fact]
    public void TestMyOptionGenericType() =>
        Assert.Equal("MyOption`1(T=Tuple2<Boolean, Boolean>)", Extract<MyOption<Tuple2<bool, bool>>>());

    [Fact]
    public void TestMyTuple() =>
        Assert.Equal("Tuple1<MyTuple`2(T0=Boolean, T1=Double)>", Extract<Tuple1<MyTuple<bool, double>>>());

    /// <summary>A factory for the subclasses of a type, too, has the type as its type
    /// parameter.</summary>
    [Fact]
    public void TestMyTupleHierarchy()
    {
        Assert.Equal("MyTuple2(T0=String, T1=Boolean)", Extract<MyTuple2>());
        Assert.Equal(
            "Tuple1<MyTuple3`1(T0=Tuple2<Single, String>, T1=Boolean)>",
            Extract<Tuple1<MyTuple3<Tuple2<float, string>>>>());
    }

    [Fact]
    public void TestMissingTypeInfo() =>
        AssertInvalid<MyFaulty>("TypeInfoFactory returned invalid TypeInformation 'null'.");

    /// <summary>The factory decides whether it needs the type information of a parameter.</summary>
    [Fact]
    public void TestGenericParameterWithoutTypeInfo()
    {
        Assert.Equal("MyEither`2(A=Int32, B=null)", Extract<MyEither<int, object>>());
        Assert.Equal("MyEither`2(A=null, B=MyOption`1(T=null))", Extract<MyEither<Uri, MyOption<object>>>());

        // PORT NOTE: a StackOverflowError in Java
        Assert.Equal("Recursive(T0=null, T1=Int32)", Extract<Recursive>());
    }

    /// <summary>A factory can rely on the type of the type information, also if the values of the type are
    /// serialized as another type.</summary>
    [Fact]
    public void TestNullableGenericParameter()
    {
        Assert.Equal("Typed`1(T=Int32)", Extract<Typed<int?>>());
        Assert.Equal("Typed`1(T=BasicArrayTypeInfo<Int32>)", Extract<Typed<int?[]>>());
        Assert.Equal("Typed`1(T=String)", Extract<Typed<string>>());
    }

    /// <summary>A factory can use the type information of its parameters for the fields of a tuple or a
    /// POJO.</summary>
    [Fact]
    public void TestNullableGenericParameterAsField()
    {
        var typeInfo = Assert.IsType<TupleTypeInfo<Pair<int?>>>(TypeInformation.Of<Pair<int?>>());

        Assert.Equal(
            new TupleTypeInfo<Pair<int?>>(BasicTypeInfo.IntTypeInfo, BasicTypeInfo.IntTypeInfo), typeInfo);
        Assert.Equal(
            TypeInformation.Of<Named<int?>>(),
            new PojoTypeInfo<Named<int?>>(
                [new PojoField(typeof(Named<int?>).GetField("Value")!, CreateTypeInfoForParameter<int?>())]));

        static TypeInformation CreateTypeInfoForParameter<T>() => PairFactory<T>.LastTypeInfo!;
    }

    /// <summary>All kinds of types can have a factory.</summary>
    [Fact]
    public void TestOtherKindsOfTypes()
    {
        Assert.Equal("Struct()", Extract<Struct>());
        Assert.Equal("Enum()", Extract<Enum>());
        Assert.Equal("Tuple2<Struct(), Enum()>", Extract<Tuple2<Struct?, Enum?>>());
        Assert.Equal("TupleWithFactory(T0=Int32)", Extract<TupleWithFactory>());
        Assert.Equal("ValueWithFactory()", Extract<ValueWithFactory>());

        // only the hierarchy of classes is considered
        Assert.Equal("Interface()", Extract<Interface>());
        AssertInvalid<Implementation>("It cannot be used as a POJO");
    }

    [Fact]
    public void TestRegisterFactory()
    {
        AssertInvalid<Registered>("It cannot be used as a POJO");

        TypeExtractor.RegisterFactory(typeof(Registered), typeof(TestFactory<>));
        Assert.Equal("Registered()", Extract<Registered>());
        Assert.Equal("RegisteredSubclass()", Extract<RegisteredSubclass>());
        Assert.Equal("Tuple1<Registered()>", Extract<Tuple1<Registered>>());

        // PORT NOTE: Java also rejects the same factory
        TypeExtractor.RegisterFactory(typeof(Registered), typeof(TestFactory<>));
        var exception = Assert.Throws<InvalidTypesException>(
            () => TypeExtractor.RegisterFactory(typeof(Registered), typeof(OtherFactory<>)));
        Assert.Equal(
            $"A TypeInfoFactory for type '{typeof(Registered)}' is already registered.", exception.Message);
        Assert.Equal("Registered()", Extract<Registered>());
    }

    [Fact]
    public void TestRegisterIllegalFactory()
    {
        foreach (Type factory in new[] { typeof(string), typeof(TypeInfoFactory) })
        {
            var exception = Assert.Throws<ArgumentException>(
                () => TypeExtractor.RegisterFactory(typeof(TypeInfoFactoryTest), factory));
            Assert.Equal("Class is not a TypeInfoFactory.", exception.Message);
        }
        Assert.Throws<ArgumentNullException>(
            () => TypeExtractor.RegisterFactory(null!, typeof(TestFactory<>)));
        Assert.Throws<ArgumentNullException>(
            () => TypeExtractor.RegisterFactory(typeof(TypeInfoFactoryTest), null!));
    }

    [Fact]
    public void TestRegisterFactoryForGenericType()
    {
        TypeExtractor.RegisterFactory(typeof(RegisteredGeneric<>), typeof(TestFactory<>));
        TypeExtractor.RegisterFactory(typeof(RegisteredGeneric<int>), typeof(OtherFactory<>));

        // PORT NOTE: Java's factory does not get the generic parameters of a registered type
        Assert.Equal("RegisteredGeneric`1(T=String)", Extract<RegisteredGeneric<string>>());
        Assert.Equal("Other RegisteredGeneric`1(T=Int32)", Extract<RegisteredGeneric<int>>());
    }

    [Fact]
    public void TestRegisterFactoryForBasicType()
    {
        TypeExtractor.RegisterFactory(typeof(char), typeof(CharFactory));
        Assert.Equal(BasicTypeInfo.CharTypeInfo, TypeInformation.Of<char>());
        Assert.True(CharFactory.IsCalled);
    }

    /// <summary>As in Java, a factory for <c>object</c> has no effect. It would otherwise be used for
    /// all types.</summary>
    [Fact]
    public void TestRegisterFactoryForObject()
    {
        TypeExtractor.RegisterFactory(typeof(object), typeof(TestFactory<>));
        AssertInvalid<object>("Only basic types such as int, string, decimal and DateTime");
    }

    /// <summary>The closest factory is used. At the same level, a registered factory has a higher
    /// precedence than an attribute.</summary>
    [Fact]
    public void TestPrecedence()
    {
        Assert.Equal("Level1()", Extract<Level1>());
        Assert.Equal("Level1()", TypeExtractor.GetForObject(new Level1()).ToString());
        Assert.Equal("Level2()", Extract<Level2>());

        TypeExtractor.RegisterFactory(typeof(Level2), typeof(OtherFactory<>));
        Assert.Equal("Level1()", Extract<Level1>());
        Assert.Equal("Other Level2()", Extract<Level2>());
        Assert.Equal("Level3()", Extract<Level3>());

        TypeExtractor.RegisterFactory(typeof(Level3), typeof(OtherFactory<>));
        Assert.Equal("Other Level3()", Extract<Level3>());
    }

    /// <summary>In Java, a factory can return any type information, with an unchecked cast.</summary>
    [Fact]
    public void TestFactoryOfOtherType()
    {
        AssertInvalid<IntLikeSubclass>(
            $"Its TypeInfoFactory '{typeof(IntLikeTypeInfoFactory)}' creates type information for"
                + $" '{typeof(IntLike)}'.");
        AssertInvalid<Tuple1<IntLikeSubclass>>($"type '{typeof(IntLikeSubclass)}' of field F0 in ");
        AssertInvalid<OtherOption<int>>("Its TypeInfoFactory ");
        AssertInvalid<WithIncompleteFactory>("Its TypeInfoFactory ");
        AssertInvalid<Edge<int, string>>("Its TypeInfoFactory ");
        Assert.Equal("Edge`2(K=Int32, V=Int32)", Extract<Edge<int, int>>());
    }

    [Fact]
    public void TestFactoryForArray()
    {
        Assert.Equal("ArrayOption`1(T=Int32[])", Extract<ArrayOption<int[]>>());
        Assert.Equal(
            "ArrayOption`1(T=ObjectArrayTypeInfo<BasicArrayTypeInfo<String>>)",
            Extract<ArrayOption<string[][]>>());

        AssertInvalid<ArrayOption<int>>("Its TypeInfoFactory ");
        AssertInvalid<ArrayOption<int[,]>>("Its TypeInfoFactory ");
    }

    [Fact]
    public void TestInvalidFactory()
    {
        AssertInvalid<WithoutFactory>("TypeInfo attribute does not specify a valid TypeInfoFactory.");
        AssertInvalid<WithConstrainedFactory>("violates the constraint of type 'T'");

        Assert.Throws<MissingMethodException>(TypeInformation.Of<WithPrivateFactory>);
    }

    // --------------------------------------------------------------------------------------------
    //  Utilities
    // --------------------------------------------------------------------------------------------

    private static string Extract<T>()
    {
        TypeInformation<T> typeInfo = TypeInformation.Of<T>();
        Assert.Equal(typeInfo.ToString(), TypeExtractor.CreateTypeInfo(typeof(T)).ToString());
        return typeInfo.ToString();
    }

    private static void AssertInvalid<T>(string expectedMessage)
    {
        var exception = Assert.Throws<InvalidTypesException>(TypeInformation.Of<T>);
        Assert.StartsWith("Cannot create type information for type ", exception.Message);
        Assert.Contains(expectedMessage, exception.Message);
    }

    /// <summary>Prints the arguments of the factory.</summary>
    private sealed class TestTypeInfo<T>(
        string factory, Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters)
        : TypeInformation<T>
    {
        public override bool IsBasicType => false;

        public override bool IsTupleType => false;

        public override int Arity => 1;

        public override int TotalFields => 1;

        public override Type TypeClass => typeof(T);

        public override bool IsKeyType => false;

        public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) =>
            throw new NotSupportedException();

        public override string ToString() =>
            $"{factory}{t.Name}("
                + string.Join(", ", genericParameters.Select(p => $"{p.Key}={p.Value?.ToString() ?? "null"}"))
                + ")";

        public override bool Equals(object? obj) => ReferenceEquals(this, obj);

        public override int GetHashCode() => 0;

        public override bool CanEqual(object obj) => obj is TestTypeInfo<T>;
    }

    /// <summary>Creates the type information for every type.</summary>
    private sealed class TestFactory<T> : TypeInfoFactory<T>
    {
        public override TypeInformation<T> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new TestTypeInfo<T>("", t, genericParameters);
    }

    private sealed class OtherFactory<T> : TypeInfoFactory<T>
    {
        public override TypeInformation<T> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new TestTypeInfo<T>("Other ", t, genericParameters);
    }

    [TypeInfo(typeof(IntLikeTypeInfoFactory))]
    private class IntLike;

    private sealed class IntLikeSubclass : IntLike;

    private sealed class IntLikeTypeInfoFactory : TypeInfoFactory<IntLike>
    {
        public override TypeInformation<IntLike> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new TestTypeInfo<IntLike>("", t, genericParameters);
    }

    [TypeInfo(typeof(MyEitherTypeInfoFactory<,>))]
    private sealed class MyEither<A, B>;

    private sealed class MyEitherTypeInfoFactory<A, B> : TypeInfoFactory<MyEither<A, B>>
    {
        public override TypeInformation<MyEither<A, B>> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new TestTypeInfo<MyEither<A, B>>("", t, genericParameters);
    }

    [TypeInfo(typeof(PairFactory<>))]
    private sealed class Pair<T> : Tuple2<T, T>;

    private sealed class PairFactory<T> : TypeInfoFactory<Pair<T>>
    {
        public static TypeInformation? LastTypeInfo { get; private set; }

        public override TypeInformation<Pair<T>> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters)
        {
            LastTypeInfo = genericParameters["T"]!;
            return new TupleTypeInfo<Pair<T>>(LastTypeInfo, LastTypeInfo);
        }
    }

    public class Named<T>
    {
        public T? Value;
    }

    [TypeInfo(typeof(TypedFactory<>))]
    private sealed class Typed<T>;

    private sealed class TypedFactory<T> : TypeInfoFactory<Typed<T>>
    {
        public override TypeInformation<Typed<T>> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters)
        {
            var typeInfo = Assert.IsAssignableFrom<TypeInformation<T>>(genericParameters["T"]);
            Assert.Equal(typeof(T), typeInfo.TypeClass);
            return new TestTypeInfo<Typed<T>>("", t, genericParameters);
        }
    }

    [TypeInfo(typeof(MyOptionTypeInfoFactory<>))]
    private sealed class MyOption<T>;

    private sealed class MyOptionTypeInfoFactory<T> : TypeInfoFactory<MyOption<T>>
    {
        public override TypeInformation<MyOption<T>> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new TestTypeInfo<MyOption<T>>("", t, genericParameters);
    }

    [TypeInfo(typeof(MyOptionTypeInfoFactory<>))]
    private sealed class OtherOption<T>;

    [TypeInfo(typeof(TestFactory<>))]
    private class MyTuple<T0, T1>;

    private sealed class MyTuple2 : MyTuple<string, bool>;

    private sealed class MyTuple3<T> : MyTuple<T, bool>;

    private sealed class Recursive : MyTuple<Recursive, int>;

    [TypeInfo(typeof(FaultyTypeInfoFactory))]
    private sealed class MyFaulty;

    private sealed class FaultyTypeInfoFactory : TypeInfoFactory<MyFaulty>
    {
        public override TypeInformation<MyFaulty> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) => null!;
    }

    [TypeInfo(typeof(TestFactory<>))]
    private struct Struct;

    [TypeInfo(typeof(TestFactory<>))]
    private enum Enum;

    [TypeInfo(typeof(TestFactory<>))]
    private class TupleWithFactory<T0> : Tuple1<T0>;

    private sealed class TupleWithFactory : TupleWithFactory<int>;

    [TypeInfo(typeof(TestFactory<>))]
    private sealed class ValueWithFactory : IValue
    {
        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    /// <summary>Other tests extract the type, too, so the factory creates the usual type
    /// information.</summary>
    private sealed class CharFactory : TypeInfoFactory<char>
    {
        public static bool IsCalled { get; private set; }

        public override TypeInformation<char> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters)
        {
            IsCalled = true;
            return BasicTypeInfo.CharTypeInfo;
        }
    }

    [TypeInfo(typeof(TestFactory<>))]
    private interface Interface;

    private sealed class Implementation : Interface;

    private class Registered;

    private sealed class RegisteredSubclass : Registered;

    private sealed class RegisteredGeneric<T>;

    [TypeInfo(typeof(TestFactory<>))]
    private class Level1;

    private class Level2 : Level1;

    [TypeInfo(typeof(TestFactory<>))]
    private sealed class Level3 : Level2;

    [TypeInfo(typeof(IncompleteFactory<,>))]
    private sealed class WithIncompleteFactory;

    /// <summary>Nothing determines <typeparamref name="U"/>.</summary>
    private sealed class IncompleteFactory<T, U> : TypeInfoFactory<T>
    {
        public override TypeInformation<T> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            throw new NotSupportedException();
    }

    [TypeInfo(typeof(EdgeFactory<>))]
    private sealed class Edge<K, V>;

    /// <summary>Only supports edges whose type parameters are equal.</summary>
    private sealed class EdgeFactory<T> : TypeInfoFactory<Edge<T, T>>
    {
        public override TypeInformation<Edge<T, T>> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new TestTypeInfo<Edge<T, T>>("", t, genericParameters);
    }

    [TypeInfo(typeof(ArrayOptionFactory<>))]
    private sealed class ArrayOption<T>;

    /// <summary>Only supports options of arrays.</summary>
    private sealed class ArrayOptionFactory<T> : TypeInfoFactory<ArrayOption<T[]>>
    {
        public override TypeInformation<ArrayOption<T[]>> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new TestTypeInfo<ArrayOption<T[]>>("", t, genericParameters);
    }

    [TypeInfo(typeof(string))]
    private sealed class WithoutFactory;

    [TypeInfo(typeof(ConstrainedFactory<>))]
    private sealed class WithConstrainedFactory;

    private sealed class ConstrainedFactory<T> : TypeInfoFactory<T>
        where T : struct
    {
        public override TypeInformation<T> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            throw new NotSupportedException();
    }

    [TypeInfo(typeof(PrivateFactory))]
    private sealed class WithPrivateFactory;

    private sealed class PrivateFactory : TypeInfoFactory<WithPrivateFactory>
    {
        private PrivateFactory()
        {
        }

        public override TypeInformation<WithPrivateFactory> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            throw new NotSupportedException();
    }
}
