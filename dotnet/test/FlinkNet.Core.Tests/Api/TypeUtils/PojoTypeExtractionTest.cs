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
using FlinkNet.Tests.TestUtils.Logging;
using FlinkNet.Types;
using Microsoft.Extensions.Logging;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>
/// Pojo Type tests.
///
/// <para>Pojo is a class with a parameterless constructor whose fields are all public, or hold the value
/// of a property with a public getter and setter. Everything else is an error.</para>
///
/// <para>PORT NOTE: the fields of Java's test classes also have types that are not supported here, such as
/// <c>Object</c>. The tests that determine the type from a function do not apply here.</para>
/// </summary>
public class PojoTypeExtractionTest
{
    [Fact]
    public void TestDuplicateField()
    {
        AssertNoPojo<HasDuplicateField>(
            $"the field 'Count' of {typeof(WC)} is already contained in the hierarchy of"
                + $" {typeof(HasDuplicateField)}. Please use unique field names through your class"
                + " hierarchy.");
        AssertNoPojo<HasDuplicateProperty>($"the field 'Count' of {typeof(WC)} is already contained");
        AssertNoPojo<HasOverriddenField>(
            $"the field 'Id' of {typeof(HasVirtualProperty)} is already contained");

        // here, only the base class has a field
        AssertFields<HasOverriddenProperty>(("Id", BasicTypeInfo.IntTypeInfo));
    }

    [Fact]
    public void TestPojoWC()
    {
        CheckWCPojo(TypeInformation.Of<WC>());
        CheckWCPojo(TypeExtractor.GetForObject(new WC { Complex = new ComplexNestedClass() }));
    }

    private static void CheckWCPojo(TypeInformation typeInfo)
    {
        Assert.False(typeInfo.IsBasicType);
        Assert.False(typeInfo.IsTupleType);
        Assert.Equal(9, typeInfo.TotalFields);
        Assert.Equal(2, typeInfo.Arity);
        Assert.Equal(typeof(WC), typeInfo.TypeClass);
        var pojoType = Assert.IsType<PojoTypeInfo<WC>>(typeInfo);

        (string Field, int[] Positions)[] expectedPositions =
        [
            ("Count", [8]),
            ("Complex.Collection", [0]),
            ("Complex.Date", [1]),
            ("Complex.SomeFloat", [2]),
            ("Complex.SomeNumberWithÜnicödeNäme", [3]),
            ("Complex.ValueType", [4]),
            ("Complex.Word.f0", [5]),
            ("Complex.Word.f1", [6]),
            ("Complex.Word.f2", [7]),
            ("Complex.Word", [5, 6, 7]),
            ("Complex.Word.*", [5, 6, 7]),
            ("Complex.Word._", [5, 6, 7]),
            ("Complex", [0, 1, 2, 3, 4, 5, 6, 7]),
            ("Complex.*", [0, 1, 2, 3, 4, 5, 6, 7]),
            ("*", [0, 1, 2, 3, 4, 5, 6, 7, 8]),
            ("_", [0, 1, 2, 3, 4, 5, 6, 7, 8]),
        ];
        foreach ((string field, int[] positions) in expectedPositions)
        {
            Assert.Equal(positions, pojoType.GetFlatFields(field).Select(flatField => flatField.Position));
        }
        Assert.Equal(
            [
                typeof(IList<string>), typeof(string), typeof(float), typeof(int), typeof(MyValue),
                typeof(long), typeof(long), typeof(string), typeof(int),
            ],
            pojoType.GetFlatFields("*").Select(flatField => flatField.Type.TypeClass));

        Assert.IsType<PojoTypeInfo<ComplexNestedClass>>(pojoType.GetTypeAt(0));
        Assert.Equal(BasicTypeInfo.IntTypeInfo, pojoType.GetTypeAt(1));
        AssertFields<ComplexNestedClass>(
            ("Collection", new NullableListTypeInfo<string>()),
            ("Date", BasicTypeInfo.StringTypeInfo),
            ("SomeFloat", BasicTypeInfo.FloatTypeInfo),
            ("SomeNumberWithÜnicödeNäme", BasicTypeInfo.IntTypeInfo),
            ("ValueType", new ValueTypeInfo<MyValue>()),
            ("Word", TypeInformation.Of<Tuple3<long, long, string>>()));
    }

    [Fact]
    public void TestPojoAllPublic()
    {
        AssertFields<AllPublic>(
            ("Collection", new NullableListTypeInfo<string>()),
            ("Date", BasicTypeInfo.StringTypeInfo),
            ("FancyArray", BasicArrayTypeInfo.StringArrayTypeInfo),
            ("FancyIds", new NullableSetTypeInfo<int>()),
            ("SomeFloat", BasicTypeInfo.FloatTypeInfo),
            ("SomeNumberWithÜnicödeNäme", BasicTypeInfo.IntTypeInfo),
            ("SomethingFancy", new NullableListTypeInfo<string>()),
            ("ValueType", new ValueTypeInfo<MyValue>()),
            ("Word", TypeInformation.Of<Tuple3<long, long, string>>()));
        Assert.Equal(TypeInformation.Of<AllPublic>(), TypeExtractor.GetForObject(new AllPublic()));
    }

    // --------------------------------------------------------------------------------------------
    //  Subclasses of tuples
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestPojoExtendingTuple()
    {
        AssertFields<FromTuple>(
            ("F0", BasicTypeInfo.StringTypeInfo),
            ("F1", BasicTypeInfo.StringTypeInfo),
            ("F2", BasicTypeInfo.LongTypeInfo),
            ("Special", BasicTypeInfo.IntTypeInfo));
        Assert.Equal(
            TypeInformation.Of<FromTuple>(),
            TypeExtractor.GetForObject(new FromTuple { F0 = "", F1 = "", F2 = 0L }));

        AssertFields<PojoTuple<char, bool, short>>(
            ("ExtraField", BasicTypeInfo.CharTypeInfo),
            ("F0", BasicTypeInfo.BooleanTypeInfo),
            ("F1", BasicTypeInfo.ShortTypeInfo),
            ("F2", BasicTypeInfo.LongTypeInfo));
    }

    /// <summary>In Java, only a public field makes a subclass of a tuple a POJO.</summary>
    [Fact]
    public void TestTupleWithAdditionalProperty()
    {
        (string, TypeInformation)[] expected =
            [("Extra", BasicTypeInfo.StringTypeInfo), ("F0", BasicTypeInfo.IntTypeInfo)];
        AssertFields<TupleWithProperty>(expected);
        AssertFields<TupleWithExplicitProperty>(expected);

        // the base class stores the value
        AssertFields<TupleWithHiddenProperty>(expected);
        AssertFields<TupleWithOverriddenProperty>(expected);

        // this is not the Arity of the tuple
        AssertFields<TupleWithHiddenArity>(
            ("Arity", BasicTypeInfo.StringTypeInfo), ("F0", BasicTypeInfo.IntTypeInfo));
    }

    /// <summary>The value of the additional member would get lost if the class was a tuple.</summary>
    [Fact]
    public void TestTupleThatIsNoPojo()
    {
        AssertNoPojo<TupleWithReadOnlyProperty>("its property 'Extra' has no public setter.");
        AssertNoPojo<TupleWithHiddenField>("the field 'F0' of ");
        AssertNoPojo<TupleWithPropertyAndPrivateField>("its field '_other' is neither public nor ");
    }

    // --------------------------------------------------------------------------------------------
    //  Generic types
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestPojoWithGenerics() =>
        AssertFields<ParentSettingGenerics>(
            ("Field1", BasicTypeInfo.IntTypeInfo),
            ("Field2", BasicTypeInfo.LongTypeInfo),
            ("Field3", BasicTypeInfo.StringTypeInfo),
            ("Key", BasicTypeInfo.IntTypeInfo));

    /// <summary>Java accepts untyped generics, and uses Kryo for their fields.</summary>
    [Fact]
    public void TestPojoWithoutGenerics() =>
        AssertUnsupported(typeof(PojoWithGenerics<,>), "Its generic parameters are not specified.");

    [Fact]
    public void TestPojoWithComplexHierarchy() =>
        AssertFields<ComplexHierarchyTop>(
            // From tuple is pojo (not tuple type!)
            ("Field1", Assert.IsType<PojoTypeInfo<FromTuple>>(TypeInformation.Of<FromTuple>())),
            ("Field2", new TupleTypeInfo<Tuple1<string>>(BasicTypeInfo.StringTypeInfo)),
            ("Key", BasicTypeInfo.IntTypeInfo));

    [Fact]
    public void TestPojoWithParameterizedFields()
    {
        AssertFields<PojoWithParameterizedFields1<sbyte>>(
            (
                "Field",
                new TupleTypeInfo<Tuple2<sbyte, sbyte>>(
                    BasicTypeInfo.ByteTypeInfo, BasicTypeInfo.ByteTypeInfo)
            ));
        AssertFields<PojoWithParameterizedFields2<sbyte>>(
            ("Field", TypeInformation.Of<PojoWithGenerics<sbyte, sbyte>>()));
        AssertFields<PojoWithParameterizedFields3<int>>(
            ("Field", PrimitiveArrayTypeInfo.IntPrimitiveArrayTypeInfo));
        AssertFields<PojoWithParameterizedFields4<int>>(
            (
                "Field",
                ObjectArrayTypeInfo.GetInfoFor(
                    new TupleTypeInfo<Tuple1<int>>(BasicTypeInfo.IntTypeInfo))
            ));
    }

    /// <summary>A generic type can contain itself with other type arguments.</summary>
    [Fact]
    public void TestRecursivePojoWithTypeVariable()
    {
        AssertFields<MyType>(("Field", TypeInformation.Of<Container<double>>()));
        AssertFields<Container<double>>(("Field", BasicTypeInfo.DoubleTypeInfo));
    }

    // --------------------------------------------------------------------------------------------
    //  Recursive types
    // --------------------------------------------------------------------------------------------

    /// <summary>Java uses Kryo for a field that contains the POJO itself.</summary>
    [Fact]
    public void TestRecursivePojos()
    {
        AssertRecursive<RecursivePojo1>(typeof(RecursivePojo1), "Field");
        AssertRecursive<RecursivePojo2>(typeof(RecursivePojo2), "Field.F0");
        AssertRecursive<RecursivePojo3>(typeof(RecursivePojo3), "Field.Field");
        AssertRecursive<PojoWithRecursiveGenericField<int, string>>(
            typeof(PojoWithRecursiveGenericField<int, string>), "Parent");
        AssertRecursive<MutualPojoB>(typeof(MutualPojoB), "Field.Field");
        AssertRecursive<Container<MutualPojoB>>(typeof(MutualPojoB), "Field.Field.Field");

        static void AssertRecursive<T>(Type type, string field) =>
            AssertUnsupported(
                typeof(T), $"type '{type}' of field {field} in '{typeof(T)}': The type contains itself.");
    }

    [Fact]
    public void TestDualUseOfPojo() =>
        Assert.Equal(
            new TupleTypeInfo<Tuple2<FooBarPojo, FooBarPojo>>(
                Assert.IsType<PojoTypeInfo<FooBarPojo>>(TypeInformation.Of<FooBarPojo>()),
                TypeInformation.Of<FooBarPojo>()),
            TypeInformation.Of<Tuple2<FooBarPojo, FooBarPojo>>());

    // --------------------------------------------------------------------------------------------
    //  Fields and properties
    // --------------------------------------------------------------------------------------------

    /// <summary>Java's tests use Lombok, which generates the getters and setters.</summary>
    [Fact]
    public void TestAutoImplementedProperties() =>
        AssertFields<TestProperties>(
            ("Age", BasicTypeInfo.IntTypeInfo),
            ("IsHealthy", BasicTypeInfo.BooleanTypeInfo),
            ("Name", BasicTypeInfo.StringTypeInfo));

    [Fact]
    public void TestBeanStylePojo() =>
        AssertFields<BeanStylePojo>(
            ("Abc", BasicTypeInfo.StringTypeInfo), ("Field", BasicTypeInfo.IntTypeInfo));

    /// <summary>As in Java, case and underscores do not matter when a property looks for its field. The
    /// name in Flink is that of the property.</summary>
    [Fact]
    public void TestNamesOfPropertiesAndTheirFields()
    {
        AssertFields<PojoWithFieldNames>(
            ("CamelCase", BasicTypeInfo.IntTypeInfo),
            ("MemberPrefix", BasicTypeInfo.IntTypeInfo),
            ("SnakeCase", BasicTypeInfo.IntTypeInfo),
            ("Underscore", BasicTypeInfo.IntTypeInfo));

        AssertNoPojo<PojoWithOtherFieldName>(
            "its field '_seconds' is neither public nor that of a property. Exclude it with"
                + " [NonSerialized] if its value is not needed.");
        AssertNoPojo<PojoWithOtherFieldType>("its field '_id' is neither public nor that of a property.");
        AssertNoPojo<PojoWithIndexer>("its field '_item' is neither public nor that of a property.");
        AssertNoPojo<PojoWithFieldOfOtherProperty>(
            "its field '_id' is neither public nor that of a property.");
    }

    /// <summary>In Java, a getter or setter can also be in a subclass of the class with the
    /// field.</summary>
    [Fact]
    public void TestPropertyInOtherClassThanItsField()
    {
        AssertNoPojo<TypedPojoGetterSetterCheck>(
            "its field '_packageProtected' is neither public nor that of a property.");

        // but the class can be a base class
        AssertFields<PojoWithInheritedProperties>(
            ("Abc", BasicTypeInfo.StringTypeInfo),
            ("Extra", BasicTypeInfo.IntTypeInfo),
            ("Field", BasicTypeInfo.IntTypeInfo));
    }

    [Fact]
    public void TestPojoWithGenericFields() =>
        AssertFields<PojoWithGenericFields>(
            ("Favorited", BasicTypeInfo.BooleanTypeInfo),
            ("Users", new NullableListTypeInfo<string>()));

    /// <summary>The classes of .NET keep their data in fields that a subclass cannot change.</summary>
    [Fact]
    public void TestSubclassesOfSystemClasses()
    {
        AssertNoPojo<FancyCollectionSubtype<int>>(
            $"its base class '{typeof(HashSet<int>)}' keeps data in private fields.");
        AssertNoPojo<CustomException>("its base class 'System.Exception' keeps data in private fields.");

        // this base class has no fields
        AssertFields<CustomEventArgs>(("Id", BasicTypeInfo.IntTypeInfo));
    }

    [Fact]
    public void TestIncorrectPojos()
    {
        AssertNoPojo<IncorrectPojo>(
            "its property 'IsPrivate' has no public setter. Exclude it with [field: NonSerialized] if its"
                + " value is not needed.");
        AssertNoPojo<PojoWithPrivateSetter>("its property 'Id' has no public setter.");
        AssertNoPojo<PojoWithPrivateGetter>("its property 'Id' has no public getter.");
        AssertNoPojo<PojoWithInternalProperty>("its property 'Id' has no public getter.");
        AssertNoPojo<PojoWithInternalField>("its field 'Id' is neither public nor that of a property.");
        AssertNoPojo<PojoWithEvent>("its field 'Changed' is neither public nor that of a property.");

        AssertNoPojo<WrongCtorPojo>("it has no public parameterless constructor.");
        AssertNoPojo<PojoWithInternalConstructor>("it has no public parameterless constructor.");
        AssertNoPojo<PojoWithoutFields>("it has no fields or properties with data.");
        AssertNoPojo<PojoWithIgnoredField>("it has no fields or properties with data.");
        AssertNoPojo<PrivatePojo>("the class is not public.");
        AssertNoPojo<InternalPojo>("the class is not public.");
        AssertNoPojo<InternalTopLevelPojo>("the class is not public.");
    }

    /// <summary>The setter can be init-only, and the fields can be readonly. PORT NOTE: Java accepts
    /// <c>final</c> fields if they are public.</summary>
    [Fact]
    public void TestInitOnlyFields()
    {
        AssertFields<PojoWithInitOnlyFields>(
            ("Id", BasicTypeInfo.IntTypeInfo), ("Name", BasicTypeInfo.StringTypeInfo));
        Assert.All(GetFields<PojoWithInitOnlyFields>(), field => Assert.True(field.Field.IsInitOnly));
    }

    /// <summary>A POJO can be abstract. The objects are then of a subclass.</summary>
    [Fact]
    public void TestAbstractPojo()
    {
        using var logged = new LoggerAuditing(typeof(TypeExtractor), LogLevel.Trace);

        AssertFields<AbstractPojo>(("Id", BasicTypeInfo.IntTypeInfo));
        AssertFields<PojoWithIgnoredFields>(("Id", BasicTypeInfo.IntTypeInfo));

        Assert.DoesNotContain(logged.Messages, message => message.Contains(nameof(PojoWithIgnoredFields)));
        Assert.Contains(
            new LogEvent(
                LogLevel.Information,
                typeof(AbstractPojo)
                    + " is abstract or an interface, having a concrete type can increase performance.",
                null),
            logged.Events);
    }

    [Fact]
    public void TestIgnoredFields() =>
        AssertFields<PojoWithIgnoredFields>(("Id", BasicTypeInfo.IntTypeInfo));

    /// <summary>The type of a field is the reason why its POJO is not supported.</summary>
    [Fact]
    public void TestUnsupportedTypeOfField()
    {
        AssertUnsupported(
            typeof(PojoWithParameterizedFields3<object>),
            $"type '{typeof(object)}' of field Field in '{typeof(PojoWithParameterizedFields3<object>)}':"
                + " Only basic types such as int, string, decimal and DateTime, ");
        AssertUnsupported(
            typeof(Tuple1<Container<PrivatePojo>>),
            $"type '{typeof(PrivatePojo)}' of field F0.Field in '{typeof(Tuple1<Container<PrivatePojo>>)}':"
                + " It cannot be used as a POJO, because the class is not public.");
    }

    // --------------------------------------------------------------------------------------------
    //  Records
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestRecords()
    {
        AssertFields<TestRecord>(
            ("Id", BasicTypeInfo.IntTypeInfo), ("Name", BasicTypeInfo.StringTypeInfo));

        // the additional property needs no parameter
        AssertFields<TestSubrecord>(
            ("Extra", BasicTypeInfo.LongTypeInfo),
            ("Id", BasicTypeInfo.IntTypeInfo),
            ("Name", BasicTypeInfo.StringTypeInfo));
        AssertFields<RecordWithoutParameters>(("Id", BasicTypeInfo.IntTypeInfo));
        AssertFields<AbstractRecord>(("Id", BasicTypeInfo.IntTypeInfo));

        // the constructor sets the property, so it needs no setter
        AssertFields<RecordWithReadOnlyProperty>(("Id", BasicTypeInfo.IntTypeInfo));
    }

    [Fact]
    public void TestRecordsThatAreNoPojos()
    {
        AssertNoPojo<RecordWithOtherParameter>(
            "it has no public constructor whose parameters are all properties of the record.");
        AssertNoPojo<RecordWithOtherReadOnlyProperty>("its property 'Extra' has no public setter.");
        AssertNoPojo<PrivateRecord>("the class is not public.");

        // Java has no counterpart of record structs
        AssertUnsupported(
            typeof(RecordStruct), "Only basic types such as int, string, decimal and DateTime, ");
    }

    [Fact]
    public void TestIsRecord()
    {
        Assert.True(TypeExtractor.IsRecord(typeof(TestRecord)));
        Assert.True(TypeExtractor.IsRecord(typeof(AbstractRecord)));
        Assert.False(TypeExtractor.IsRecord(typeof(BeanStylePojo)));
        Assert.False(TypeExtractor.IsRecord(typeof(RecordStruct)));
    }

    // --------------------------------------------------------------------------------------------
    //  Access to the fields
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestGetAllDeclaredFields()
    {
        Assert.Equal(
            ["<Field>k__BackingField", "Abc", "Extra"],
            TypeExtractor.GetAllDeclaredFields(typeof(PojoWithInheritedProperties), ignoreDuplicates: false)
                .Select(field => field.Name)
                .Order(StringComparer.Ordinal));

        // the lowest one in the hierarchy
        Assert.Equal(
            [typeof(HasDuplicateField), typeof(WC)],
            TypeExtractor.GetAllDeclaredFields(typeof(HasDuplicateField), ignoreDuplicates: true)
                .Select(field => field.DeclaringType));
        var exception = Assert.Throws<InvalidTypesException>(
            () => TypeExtractor.GetAllDeclaredFields(typeof(HasDuplicateField), ignoreDuplicates: false));
        Assert.StartsWith($"the field 'Count' of {typeof(WC)} is already contained", exception.Message);
    }

    [Fact]
    public void TestGetDeclaredField()
    {
        Assert.Equal(
            typeof(WC).GetField("Complex"), TypeExtractor.GetDeclaredField(typeof(WC), "Complex"));
        Assert.Equal(
            "<Count>k__BackingField", TypeExtractor.GetDeclaredField(typeof(WC), "Count")!.Name);
        Assert.Equal(
            typeof(HasDuplicateField),
            TypeExtractor.GetDeclaredField(typeof(HasDuplicateField), "Count")!.DeclaringType);
        Assert.Null(TypeExtractor.GetDeclaredField(typeof(WC), "count"));
        Assert.Null(TypeExtractor.GetDeclaredField(typeof(PojoWithIgnoredFields), "IgnoredField"));
    }

    // --------------------------------------------------------------------------------------------
    //  Factories for the types of fields
    // --------------------------------------------------------------------------------------------

    /// <summary>The factory of a field takes precedence over that of its type.</summary>
    [Fact]
    public void TestTypeInfoAttributeOfFields()
    {
        PojoField[] fields = GetFields<PojoWithFactories>();

        Assert.Equal(
            [
                ("Extra", typeof(int), "Factory"),
                ("Field", typeof(string), "Factory"),
                ("OtherField", typeof(TypeWithFactory), "OtherFactory"),
                ("OwnField", typeof(TypeWithFactory), "Factory"),
                ("Property", typeof(long), "Factory"),
            ],
            fields.Select(
                field => (field.Name, field.TypeInformation.TypeClass, field.TypeInformation.ToString())));

        AssertUnsupported(
            typeof(PojoWithWrongFactory),
            $"type 'System.Int64' of field Id in '{typeof(PojoWithWrongFactory)}': Its TypeInfoFactory"
                + $" '{typeof(IntFactory)}' creates type information for 'System.Int32'.");
    }

    // --------------------------------------------------------------------------------------------
    //  Utilities
    // --------------------------------------------------------------------------------------------

    private static PojoField[] GetFields<T>()
        where T : class
    {
        var pojoType = Assert.IsType<PojoTypeInfo<T>>(TypeInformation.Of<T>());
        return Enumerable.Range(0, pojoType.Arity).Select(pojoType.GetPojoFieldAt).ToArray();
    }

    /// <summary>Asserts that a class is a POJO with the given fields.</summary>
    private static void AssertFields<T>(params (string Name, TypeInformation Type)[] expected)
        where T : class =>
        Assert.Equal(expected, GetFields<T>().Select(field => (field.Name, field.TypeInformation)));

    private static void AssertNoPojo<T>(string expectedReason) =>
        AssertUnsupported(
            typeof(T), $"type '{typeof(T)}': It cannot be used as a POJO, because {expectedReason}");

    private static void AssertUnsupported(Type type, string expectedMessage)
    {
        var exception = Assert.Throws<InvalidTypesException>(() => TypeExtractor.CreateTypeInfo(type));
        Assert.StartsWith("Cannot create type information for type ", exception.Message);
        Assert.Contains(expectedMessage, exception.Message);
    }

    // --------------------------------------------------------------------------------------------
    //  Test types
    // --------------------------------------------------------------------------------------------

    /// <summary>Simple test type that implements the <see cref="IValue"/> interface.</summary>
    public class MyValue : IValue
    {
        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    // test with correct pojo types
    public class WC // is a pojo
    {
        public ComplexNestedClass? Complex; // is a pojo

        public int Count { get; set; } // is a BasicType
    }

    public class HasDuplicateField : WC
    {
        public new string? Count; // duplicate
    }

    public class HasDuplicateProperty : WC
    {
        public new int Count { get; set; } // duplicate
    }

    public class HasVirtualProperty
    {
        public virtual int Id { get; set; }
    }

    public class HasOverriddenField : HasVirtualProperty
    {
        public override int Id { get; set; } // has a field of its own
    }

    public class HasOverriddenProperty : HasVirtualProperty
    {
        public override int Id
        {
            get => base.Id;
            set => base.Id = value;
        }
    }

    public class ComplexNestedClass // pojo
    {
        public static int IgnoreStaticField;

        [NonSerialized]
        public object? IgnoreTransientField;

        public string? Date; // BasicType
        public int? SomeNumberWithÜnicödeNäme; // BasicType
        public float SomeFloat; // BasicType
        public Tuple3<long, long, string>? Word; // Tuple Type with three basic types
        public MyValue? ValueType; // Value type
        public List<string>? Collection;
    }

    // all public test
    public class AllPublic : ComplexNestedClass
    {
        public List<string>? SomethingFancy; // generic type in Java
        public HashSet<int>? FancyIds; // generic type in Java
        public string[]? FancyArray; // BasicArrayType
    }

    public class FancyCollectionSubtype<T> : HashSet<T>
    {
        public int Id;
    }

    public class CustomException : Exception
    {
        public int Id;
    }

    public class CustomEventArgs : EventArgs
    {
        public int Id;
    }

    public class ParentSettingGenerics : PojoWithGenerics<int, long>
    {
        public string? Field3;
    }

    public class PojoWithGenerics<T1, T2>
    {
        public int Key;
        public T1? Field1;
        public T2? Field2;
    }

    public class ComplexHierarchyTop : ComplexHierarchy<Tuple1<string>>;

    public class ComplexHierarchy<T> : PojoWithGenerics<FromTuple, T>;

    // extends from Tuple and adds a field
    public class FromTuple : Tuple3<string, string, long>
    {
        public int Special;
    }

    public class PojoTuple<A, B, C> : Tuple3<B, C, long>
    {
        public A? ExtraField;
    }

    public class TupleWithProperty : Tuple1<int>
    {
        public virtual string? Extra { get; set; }
    }

    public class TupleWithExplicitProperty : Tuple1<int>
    {
        private string? _extra;

        public string? Extra
        {
            get => _extra;
            set => _extra = value;
        }
    }

    public class TupleWithHiddenProperty : TupleWithProperty
    {
        public new string? Extra => base.Extra;
    }

    public class TupleWithOverriddenProperty : TupleWithProperty
    {
        public override string? Extra
        {
            get => base.Extra;
            set => base.Extra = value;
        }
    }

    public class TupleWithHiddenArity : Tuple1<int>
    {
        public new string? Arity { get; set; }
    }

    public class TupleWithReadOnlyProperty : Tuple1<int>
    {
        public string Extra { get; } = "";
    }

    public class TupleWithHiddenField : Tuple1<int>
    {
        public new string F0 = "";
    }

    public class TupleWithPropertyAndPrivateField : TupleWithProperty
    {
        private int _other;

        public void Increment() => _other++;
    }

    public class PojoWithParameterizedFields1<Z>
    {
        public Tuple2<Z, Z>? Field;
    }

    public class PojoWithParameterizedFields2<Z>
    {
        public PojoWithGenerics<Z, Z>? Field;
    }

    public class PojoWithParameterizedFields3<Z>
    {
        public Z[]? Field;
    }

    public class PojoWithParameterizedFields4<Z>
    {
        public Tuple1<Z>[]? Field;
    }

    public class Container<T>
    {
        public T? Field;
    }

    public class MyType : Container<Container<double>>;

    public class RecursivePojo1
    {
        public RecursivePojo1? Field;
    }

    public class RecursivePojo2
    {
        public Tuple1<RecursivePojo2>? Field;
    }

    public class RecursivePojo3
    {
        public NestedPojo? Field;
    }

    public class NestedPojo
    {
        public RecursivePojo3? Field;
    }

    public class PojoWithRecursiveGenericField<K, V>
    {
        public PojoWithRecursiveGenericField<K, V>? Parent;
    }

    public class MutualPojoA
    {
        public MutualPojoB? Field;
    }

    public class MutualPojoB
    {
        public MutualPojoA? Field;
    }

    public class FooBarPojo
    {
        public int Foo, Bar;
    }

    public class TestProperties
    {
        public int Age { get; set; } = 10;

        public bool IsHealthy { get; set; }

        public string? Name { get; set; }

        // has no data
        public bool IsAdult => Age >= 18;
    }

    // correct pojo
    public class BeanStylePojo
    {
        public string? Abc;

        public int Field { get; set; }
    }

    public class PojoWithInheritedProperties : BeanStylePojo
    {
        public int Extra;
    }

    public class PojoWithFieldNames
    {
        private int _underscore;
        private int camelCase;
        private int snake_case;
        private int member_Prefix_;

        public int Underscore
        {
            get => _underscore;
            set => _underscore = value;
        }

        public int CamelCase
        {
            get => camelCase;
            set => camelCase = value;
        }

        public int SnakeCase
        {
            get => snake_case;
            set => snake_case = value;
        }

        public int MemberPrefix
        {
            get => member_Prefix_;
            set => member_Prefix_ = value;
        }
    }

    public class PojoWithOtherFieldName
    {
        private int _seconds;

        public int Minutes
        {
            get => _seconds / 60;
            set => _seconds = value * 60;
        }
    }

    public class PojoWithOtherFieldType
    {
        private int _id;

        public long Id
        {
            get => _id;
            set => _id = (int)value;
        }
    }

    public class PojoWithIndexer
    {
        private int _item;

        public int this[int index]
        {
            get => _item;
            set => _item = value;
        }
    }

    public class PojoWithFieldOfOtherProperty
    {
        // the property has a field of its own
        private int _id;

        public int Id { get; set; }

        public void Increment() => _id++;
    }

    public class GenericPojoGetterSetterCheck<T>
    {
        protected T? _packageProtected;
    }

    public class TypedPojoGetterSetterCheck : GenericPojoGetterSetterCheck<string>
    {
        public string? PackageProtected
        {
            get => _packageProtected;
            set => _packageProtected = value;
        }
    }

    public class IncorrectPojo
    {
        // setter is missing (intentional)
        public int IsPrivate { get; }
    }

    public class PojoWithPrivateSetter
    {
        public int Id { get; private set; }
    }

    public class PojoWithPrivateGetter
    {
        public int Id { private get; set; }
    }

    public class PojoWithInternalProperty
    {
        internal int Id { get; set; }
    }

    public class PojoWithInternalField
    {
        internal int Id = 1;
    }

    public class PojoWithEvent
    {
        public int Id;

        public event Action? Changed;

        public void Change() => Changed?.Invoke();
    }

    public class WrongCtorPojo(int a)
    {
        public int A = a;
    }

    public class PojoWithInternalConstructor
    {
        public int Id;

        internal PojoWithInternalConstructor()
        {
        }
    }

    public class PojoWithoutFields
    {
        public int Id => 1;
    }

    public class PojoWithIgnoredField
    {
        [NonSerialized]
        public int Id;
    }

    private sealed class PrivatePojo
    {
        public int Id = 1;
    }

    internal sealed class InternalPojo
    {
        public int Id = 1;
    }

    public class PojoWithInitOnlyFields
    {
        public readonly int Id;

        public string? Name { get; init; }
    }

    public abstract class AbstractPojo
    {
        public int Id;
    }

    public class PojoWithIgnoredFields
    {
        public const int Constant = 1;

        public static readonly object StaticField = new();

        public int Id;

        [NonSerialized]
        public int IgnoredField;

        [NonSerialized]
        private int _ignoredPrivateField;

        public static object? StaticProperty { get; set; }

        [field: NonSerialized]
        public object? IgnoredProperty { get; set; }

        [field: NonSerialized]
        public event Action? Changed;

        public void Change()
        {
            _ignoredPrivateField++;
            Changed?.Invoke();
        }
    }

    public class PojoWithGenericFields
    {
        public bool Favorited { get; set; }

        public ICollection<string>? Users { get; set; }
    }

    public record TestRecord(int Id, string? Name);

    public record TestSubrecord(int Id, string? Name) : TestRecord(Id, Name)
    {
        public long Extra { get; init; }
    }

    public record RecordWithoutParameters
    {
        public int Id { get; set; }
    }

    public abstract record AbstractRecord(int Id);

    public record RecordWithReadOnlyProperty(int Id)
    {
        public int Id { get; } = Id;
    }

    public record RecordWithOtherParameter(string Text)
    {
        [field: NonSerialized]
        public string Text { get; } = Text;

        public int Length { get; } = Text.Length;
    }

    public record RecordWithOtherReadOnlyProperty(int Id)
    {
        public int Extra { get; } = Id + 1;
    }

    private sealed record PrivateRecord(int Id);

    public record struct RecordStruct(int Id);

    [TypeInfo(typeof(Factory<TypeWithFactory>))]
    public class TypeWithFactory;

    public class PojoWithFactories
    {
        [TypeInfo(typeof(IntFactory))]
        public int? Extra;

        [TypeInfo(typeof(Factory<>))]
        public string? Field;

        [TypeInfo(typeof(OtherFactory))]
        public TypeWithFactory? OtherField;

        public TypeWithFactory? OwnField;

        [TypeInfo(typeof(Factory<>))]
        public long Property { get; set; }
    }

    public class PojoWithWrongFactory
    {
        [TypeInfo(typeof(IntFactory))]
        public long Id;
    }

    private class Factory<T> : TypeInfoFactory<T>
    {
        public override TypeInformation<T> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new FactoryTypeInfo<T>("Factory");
    }

    private sealed class IntFactory : Factory<int>;

    private sealed class OtherFactory : TypeInfoFactory<TypeWithFactory>
    {
        public override TypeInformation<TypeWithFactory> CreateTypeInfo(
            Type t, IReadOnlyDictionary<string, TypeInformation?> genericParameters) =>
            new FactoryTypeInfo<TypeWithFactory>("OtherFactory");
    }

    private sealed class FactoryTypeInfo<T>(string factory) : TypeInformation<T>
    {
        public override bool IsBasicType => false;

        public override bool IsTupleType => false;

        public override int Arity => 1;

        public override int TotalFields => 1;

        public override Type TypeClass => typeof(T);

        public override bool IsKeyType => false;

        public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) =>
            throw new NotSupportedException();

        public override string ToString() => factory;

        public override bool Equals(object? obj) => obj is FactoryTypeInfo<T>;

        public override int GetHashCode() => 0;

        public override bool CanEqual(object obj) => obj is FactoryTypeInfo<T>;
    }
}

internal sealed class InternalTopLevelPojo
{
    public int Id = 1;
}
