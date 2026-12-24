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

using System.Reflection;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.ComparatorTestUtils;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A test for the <see cref="PojoSerializer{T}"/>.</summary>
public class PojoSerializerTest : SerializerTestBase<PojoSerializerTest.TestUserClass>
{
    protected override TypeSerializer<TestUserClass> CreateSerializer() =>
        CreateSerializer<TestUserClass>();

    protected override int ExpectedLength => -1;

    protected override TestUserClass[] GetTestData() =>
    [
        new()
        {
            Dumm1 = 1870523041,
            Dumm2 = "foo",
            Dumm3 = 0.37,
            Dumm4 = new(1, 2, 3),
            Dumm5 = 1766448000000L,
            NestedClass = new() { Dumm1 = -5, Dumm2 = "foo@boo", Dumm3 = 1.5, Dumm4 = new(10, 11, 12) },
        },
        new()
        {
            Dumm1 = -1870523041,
            Dumm2 = "bar",
            Dumm3 = double.NaN,
            Dumm4 = new(4, 5, 6),
            Dumm5 = null,
            NestedClass = new() { Dumm1 = 5, Dumm2 = "bar@bas", Dumm3 = -1.5, Dumm4 = new(20, 21, 22) },
        },
        new(),
        new()
        {
            Dumm1 = 7,
            Dumm2 = "bar",
            Dumm3 = -0.0,
            Dumm4 = new(4, 5, 6),
            Dumm5 = 0,
            NestedClass = new(),
        },
    ];

    /// <summary>This tests if the hashes returned by the pojo and tuple comparators are the
    /// same.</summary>
    [Fact]
    public void TestTuplePojoTestEquality()
    {
        var pojo = new TestUserClass
        {
            Dumm2 = "abc",
            NestedClass = new() { Dumm1 = 1, Dumm2 = "haha", Dumm3 = 4d, Dumm4 = new(5, 4, 3) },
        };

        // test with a simple, string-key first.
        Assert.Equal(
            CreateComparator<Tuple1<string>>("f0").Hash(new("haha")),
            CreateComparator<TestUserClass>("NestedClass.Dumm2").Hash(pojo));

        // the fields of the tuple are in another order
        var fieldKey = new ExpressionKeys<Tuple3<int, string, double>>(
            [1, 0, 2], TypeInformation.Of<Tuple3<int, string, double>>());
        var expressKey = new ExpressionKeys<TestUserClass>(
            ["NestedClass.Dumm2", "NestedClass.Dumm1", "NestedClass.Dumm3"],
            TypeInformation.Of<TestUserClass>());
        Assert.True(fieldKey.AreCompatible(expressKey));
        Assert.Equal(
            CreateComparator<Tuple3<int, string, double>>("f1", "f0", "f2").Hash(new(1, "haha", 4d)),
            CreateComparator<TestUserClass>("NestedClass.Dumm2", "NestedClass.Dumm1", "NestedClass.Dumm3")
                .Hash(pojo));
    }

    // --------------------------------------------------------------------------------------------
    //  Configuration snapshotting & reconfiguring tests
    // --------------------------------------------------------------------------------------------

    /// <summary>Verifies that reconfiguring with a config snapshot of a preceding POJO serializer with
    /// different POJO type will result in INCOMPATIBLE.</summary>
    [Fact]
    public void TestReconfigureWithDifferentPojoType()
    {
        TypeSerializerSnapshot<SubTestUserClassB> oldSnapshot =
            WriteAndReadSnapshot(CreateSerializer<SubTestUserClassB>());

        Assert.True(
            CreateSerializer<SubTestUserClassA>()
                .SnapshotConfiguration()
                .ResolveSchemaCompatibilityUntyped(oldSnapshot)
                .IsIncompatible());
    }

    /// <summary>Tests that reconfiguration correctly reorders subclass registrations to their previous
    /// order.</summary>
    [Fact]
    public void TestReconfigureDifferentSubclassRegistrationOrder()
    {
        TypeSerializerSnapshot<TestUserClass> oldSnapshot = WriteAndReadSnapshot(
            CreateSerializer<TestUserClass>(typeof(SubTestUserClassA), typeof(SubTestUserClassB)));

        // test with B registered before A
        PojoSerializer<TestUserClass> serializer =
            CreateSerializer<TestUserClass>(typeof(SubTestUserClassB), typeof(SubTestUserClassA));
        TypeSerializerSchemaCompatibility<TestUserClass> result =
            serializer.SnapshotConfiguration().ResolveSchemaCompatibility(oldSnapshot);

        Assert.True(result.IsCompatibleWithReconfiguredSerializer());
        // check that registration ids remains the same
        AssertSubclasses(
            Assert.IsType<PojoSerializer<TestUserClass>>(result.GetReconfiguredSerializer()),
            registered: [typeof(SubTestUserClassA), typeof(SubTestUserClassB)],
            nonRegistered: []);
    }

    /// <summary>Tests that reconfiguration repopulates previously cached subclass
    /// serializers.</summary>
    [Fact]
    public void TestReconfigureRepopulateNonregisteredSubclassSerializerCache()
    {
        // don't register any subclasses
        TypeSerializerSchemaCompatibility<TestUserClass> result = CreateSerializer<TestUserClass>()
            .SnapshotConfiguration()
            .ResolveSchemaCompatibility(CreateSnapshotWithNonRegisteredSubclasses());

        Assert.True(result.IsCompatibleWithReconfiguredSerializer());
        AssertSubclasses(
            Assert.IsType<PojoSerializer<TestUserClass>>(result.GetReconfiguredSerializer()),
            registered: [],
            nonRegistered: [typeof(SubTestUserClassA), typeof(SubTestUserClassB)]);
    }

    /// <summary>
    /// Tests that: - Previous Pojo serializer did not have registrations, and created cached serializers
    /// for subclasses - On restore, it had those subclasses registered.
    ///
    /// <para>In this case, after reconfiguration, the cache should be repopulated, and registrations
    /// should also exist for the subclasses.</para>
    ///
    /// <para>Note: the cache still needs to be repopulated because previous data of those subclasses were
    /// written with the cached serializers. In this case, the repopulated cache has reconfigured
    /// serializers for the subclasses so that previous written data can be read, but the registered
    /// serializers for the subclasses do not necessarily need to be reconfigured since they will only be
    /// used to write new data.</para>
    /// </summary>
    [Fact]
    public void TestReconfigureWithPreviouslyNonregisteredSubclasses()
    {
        TypeSerializerSchemaCompatibility<TestUserClass> result =
            CreateSerializer<TestUserClass>(typeof(SubTestUserClassA), typeof(SubTestUserClassB))
                .SnapshotConfiguration()
                .ResolveSchemaCompatibility(CreateSnapshotWithNonRegisteredSubclasses());

        Assert.True(result.IsCompatibleWithReconfiguredSerializer());
        AssertSubclasses(
            Assert.IsType<PojoSerializer<TestUserClass>>(result.GetReconfiguredSerializer()),
            registered: [typeof(SubTestUserClassA), typeof(SubTestUserClassB)],
            nonRegistered: [typeof(SubTestUserClassA), typeof(SubTestUserClassB)]);
    }

    private static TypeSerializerSnapshot<TestUserClass> CreateSnapshotWithNonRegisteredSubclasses()
    {
        PojoSerializer<TestUserClass> serializer = CreateSerializer<TestUserClass>();

        // create cached serializers for SubTestUserClassA and SubTestUserClassB
        serializer.GetSubclassSerializer(typeof(SubTestUserClassA));
        serializer.GetSubclassSerializer(typeof(SubTestUserClassB));

        AssertSubclasses(
            serializer,
            registered: [],
            nonRegistered: [typeof(SubTestUserClassA), typeof(SubTestUserClassB)]);
        return WriteAndReadSnapshot(serializer);
    }

    private static void AssertSubclasses(
        PojoSerializer<TestUserClass> serializer, Type[] registered, Type[] nonRegistered)
    {
        Assert.Equal(registered, serializer.RegisteredSubclasses.Select(subclass => subclass.Subclass));
        // the order of these does not matter
        Assert.Equal(
            nonRegistered.ToHashSet(),
            serializer.NonRegisteredSubclasses.Select(subclass => subclass.Subclass).ToHashSet());
    }

    // --------------------------------------------------------------------------------------------
    //  Serialized format
    // --------------------------------------------------------------------------------------------

    /// <summary>A header byte tells the class of the object. Every field starts with a byte that tells
    /// whether it is null.</summary>
    [Fact]
    public void TestSerializedFormat()
    {
        // only the registrations of subclasses are numbered
        PojoSerializer<Animal> serializer =
            CreateSerializer<Animal>(typeof(Animal), typeof(Owner), typeof(Cat));
        byte[] idAndName = [0, 0, 0, 0, 7, 0, 2, (byte)'a'];

        AssertFormat([1], null!);
        AssertFormat([2, .. idAndName], new Animal { Id = 7, Name = "a" });
        AssertFormat([2, 0, 0, 0, 0, 7, 1], new Animal { Id = 7 });

        // The number of the registration, and the object in the format of the subclass. As a nested POJO,
        // the owner has a header of its own.
        AssertFormat([8, 0, 2, .. idAndName, 1], new Cat { Id = 7, Name = "a" });
        AssertFormat(
            [8, 0, 2, .. idAndName, 0, 2, 0, 2, (byte)'b'],
            new Cat { Id = 7, Name = "a", Owner = new Owner { Name = "b" } });

        // the name of the class, and the object in the format of the subclass
        var dogName = new DataOutputSerializer(64);
        dogName.WriteUTF(
            "FlinkNet.Tests.Api.TypeUtils.Runtime.PojoSerializerTest+Dog, FlinkNet.Core.Tests");
        AssertFormat(
            [4, .. dogName.GetCopyOfBuffer(), 2, 0, 1, .. idAndName],
            new Dog { Id = 7, Name = "a", Barks = true });

        void AssertFormat(byte[] expected, Animal animal)
        {
            Assert.Equal(expected, Write(serializer, animal));
            Assert.Equal(expected, Copy(serializer, expected));
            Assert.Equal(expected, Write(serializer, Read(serializer, expected)));
            Assert.Equal(expected, Write(serializer, Read(serializer, expected, new Dog { Id = 9 })));
            Assert.Equal(expected, Write(serializer, serializer.Copy(animal)));
            Assert.Equal(animal?.GetType(), Read(serializer, expected)?.GetType());
        }
    }

    [Fact]
    public void TestCorruptedData()
    {
        PojoSerializer<Animal> serializer = CreateSerializer<Animal>(typeof(Cat));

        AssertCorrupted("Unknown POJO flags 0, this should not happen.", 0);
        AssertCorrupted("Unknown POJO flags 48, this should not happen.", 48);
        AssertCorrupted(
            $"The serialized POJO is of the registered subclass 1 of {typeof(Animal)}, but only 1 subclasses"
                + " are registered.",
            [8, 1]);

        AssertCorrupted(
            $"The serialized POJO is of {typeof(Owner)}, which is not a subclass of {typeof(Animal)}.",
            [4, .. WriteName($"{typeof(Owner)}, FlinkNet.Core.Tests")]);
        AssertCorrupted(
            "Could not find class 'FlinkNet.Tests.Unknown, FlinkNet.Core.Tests' in the current runtime.",
            [4, .. WriteName("FlinkNet.Tests.Unknown, FlinkNet.Core.Tests")]);

        void AssertCorrupted(string message, params byte[] data)
        {
            Assert.Equal(message, Assert.Throws<IOException>(() => Read(serializer, data)).Message);
            Assert.Equal(message, Assert.Throws<IOException>(() => Copy(serializer, data)).Message);
        }

        static byte[] WriteName(string name)
        {
            var output = new DataOutputSerializer(64);
            output.WriteUTF(name);
            return output.GetCopyOfBuffer();
        }
    }

    /// <summary>The field was nullable when the POJO was written. PORT NOTE: in Java, this is a
    /// <c>NullPointerException</c>.</summary>
    [Fact]
    public void TestNullForFieldThatCannotBeNull()
    {
        PojoSerializer<Dog> serializer = CreateSerializer<Dog>();
        byte[] data = [2, 0, 1, 1, 1];

        var exception = Assert.Throws<IOException>(() => Read(serializer, data));
        Assert.Equal(
            $"The serialized POJO contains null for the field 'Id' of {typeof(Animal)}, which has the"
                + " non-nullable type System.Int32. Use a nullable type instead.",
            exception.Message);
    }

    // --------------------------------------------------------------------------------------------
    //  Reuse and copies
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestReuse()
    {
        PojoSerializer<TestUserClass> serializer = CreateSerializer<TestUserClass>();
        TestUserClass[] testData = GetTestData();
        TestUserClass record = testData[0];

        foreach (Func<TestUserClass, TestUserClass> read in new Func<TestUserClass, TestUserClass>[]
        {
            reuse => serializer.Copy(record, reuse),
            reuse => Read(serializer, Write(serializer, record), reuse),
        })
        {
            var reuse = new TestUserClass { Dumm4 = new(), NestedClass = new() { Dumm4 = new() } };
            object[] parts = [reuse, reuse.Dumm4, reuse.NestedClass, reuse.NestedClass.Dumm4];

            TestUserClass result = read(reuse);
            Assert.Equal(record, result);
            Assert.Same(parts[0], result);
            Assert.Same(parts[1], result.Dumm4);
            Assert.Same(parts[2], result.NestedClass);
            Assert.Same(parts[3], result.NestedClass!.Dumm4);

            // there is nothing to reuse for the fields that are null
            reuse = new TestUserClass();
            Assert.Same(reuse, read(reuse));
            Assert.Equal(record, reuse);

            // objects of other classes cannot be reused
            var subclass = new SubTestUserClassA { NestedClass = new() };
            result = read(subclass);
            Assert.Equal(record, result);
            Assert.NotSame(subclass, result);
            Assert.NotSame(subclass.NestedClass, result.NestedClass);
            Assert.Equal(new SubTestUserClassA { NestedClass = new() }, subclass);
        }
    }

    [Fact]
    public void TestReuseOfSubclasses()
    {
        PojoSerializer<Animal> serializer = CreateSerializer<Animal>(typeof(Cat));

        foreach (Animal animal in new Animal[]
        {
            new Cat { Id = 1, Owner = new Owner { Name = "b" } }, new Dog { Id = 2, Barks = true },
        })
        {
            byte[] data = Write(serializer, animal);
            Animal reuse = animal is Cat ? new Cat { Owner = new Owner() } : new Dog();
            Owner? owner = (reuse as Cat)?.Owner;

            Assert.Same(reuse, serializer.Copy(animal, reuse));
            Assert.Equal(data, Write(serializer, reuse));
            Assert.Same(owner, (reuse as Cat)?.Owner);

            reuse.Id = 0;
            Assert.Same(reuse, Read(serializer, data, reuse));
            Assert.Equal(data, Write(serializer, reuse));
            Assert.Same(owner, (reuse as Cat)?.Owner);

            var other = new Animal { Id = 3 };
            Assert.NotSame(other, serializer.Copy(animal, other));
            Assert.NotSame(other, Read(serializer, data, other));
            Assert.Equal(3, other.Id);
        }

        // PORT NOTE: Java creates a second serializer to copy the objects of a registered subclass
        Assert.Equal(
            [typeof(Dog)], serializer.NonRegisteredSubclasses.Select(subclass => subclass.Subclass));
    }

    /// <summary>All objects could share the initial value of a field, so it must not be
    /// changed.</summary>
    [Fact]
    public void TestInitialValuesAreNotReused()
    {
        PojoSerializer<PojoWithSharedValue> serializer = CreateSerializer<PojoWithSharedValue>();
        var record = new PojoWithSharedValue { Owner = new Owner { Name = "a" } };

        Assert.Equal("a", serializer.Copy(record).Owner!.Name);
        Assert.Equal("a", Read(serializer, Write(serializer, record)).Owner!.Name);
        Assert.Equal("shared", PojoWithSharedValue.SharedOwner.Name);
        Assert.Equal("shared", new PojoWithSharedValue().Owner!.Name);
    }

    /// <summary>A field that is null stays null, whatever its initial value is.</summary>
    [Fact]
    public void TestNullReplacesInitialValue()
    {
        PojoSerializer<PojoWithSharedValue> serializer = CreateSerializer<PojoWithSharedValue>();
        var record = new PojoWithSharedValue { Owner = null };

        Assert.Null(serializer.Copy(record).Owner);
        Assert.Null(serializer.Copy(record, new PojoWithSharedValue()).Owner);
        Assert.Null(Read(serializer, [2, 1]).Owner);
        Assert.Null(Read(serializer, [2, 1], new PojoWithSharedValue()).Owner);
    }

    [Fact]
    public void TestCreateInstance()
    {
        TestUserClass instance = CreateSerializer<TestUserClass>().CreateInstance();

        Assert.Equal(
            new TestUserClass { Dumm2 = "", Dumm4 = new(), Dumm5 = 0, NestedClass = instance.NestedClass },
            instance);
        Assert.Equal(new NestedTestUserClass { Dumm2 = "", Dumm4 = new() }, instance.NestedClass);
    }

    /// <summary>As in Java, the serializer accesses the fields directly.</summary>
    [Fact]
    public void TestGettersAndSettersAreNotCalled()
    {
        PojoSerializer<PojoWithStrictProperty> serializer = CreateSerializer<PojoWithStrictProperty>();
        var record = new PojoWithStrictProperty();

        Assert.Equal([2, 0, 0, 0, 0, 5], Write(serializer, record));
        Assert.Equal([2, 0, 0, 0, 0, 5], Write(serializer, serializer.Copy(record)));
        Assert.Equal([2, 0, 0, 0, 0, 6], Write(serializer, Read(serializer, [2, 0, 0, 0, 0, 6])));
    }

    // --------------------------------------------------------------------------------------------
    //  Duplicates and equality
    // --------------------------------------------------------------------------------------------

    [Fact]
    public void TestDuplicatesAreIndependent()
    {
        PojoSerializer<TestUserClass> serializer =
            CreateSerializer<TestUserClass>(typeof(SubTestUserClassA));
        serializer.GetSubclassSerializer(typeof(SubTestUserClassB));
        PojoSerializer<TestUserClass> duplicate = serializer.Duplicate();

        AssertSubclasses(duplicate, [typeof(SubTestUserClassA)], [typeof(SubTestUserClassB)]);
        duplicate.GetSubclassSerializer(typeof(OtherSubTestUserClass));
        AssertSubclasses(serializer, [typeof(SubTestUserClassA)], [typeof(SubTestUserClassB)]);

        // the serializers of other POJOs are duplicated, too, but not those without a state
        Assert.NotSame(GetSerializers(serializer)["NestedClass"], GetSerializers(duplicate)["NestedClass"]);
        Assert.Same(GetSerializers(serializer)["Dumm1"], GetSerializers(duplicate)["Dumm1"]);
        Assert.NotSame(
            serializer.RegisteredSubclasses[0].Serializer, duplicate.RegisteredSubclasses[0].Serializer);
        Assert.NotSame(
            serializer.NonRegisteredSubclasses.First().Serializer,
            duplicate.NonRegisteredSubclasses.First().Serializer);

        static Dictionary<string, TypeSerializer> GetSerializers(PojoSerializer<TestUserClass> serializer) =>
            serializer.Fields.ToDictionary(
                field => PojoFieldUtils.GetName(field.Field!), field => field.Serializer);
    }

    [Fact]
    public void TestEquality()
    {
        PojoSerializer<Animal> serializer = CreateSerializer<Animal>(typeof(Cat), typeof(Dog));

        PojoSerializer<Animal> equal = CreateSerializer<Animal>(typeof(Cat), typeof(string), typeof(Dog));
        // the subclasses that are not registered do not matter
        equal.GetSubclassSerializer(typeof(Animal<int, int>));
        Assert.Equal(serializer, equal);
        Assert.Equal(serializer.GetHashCode(), equal.GetHashCode());

        Assert.NotEqual(serializer, CreateSerializer<Animal>());
        Assert.NotEqual(serializer, CreateSerializer<Animal>(typeof(Cat)));
        Assert.NotEqual(serializer, CreateSerializer<Animal>(typeof(Dog), typeof(Cat)));
        Assert.NotEqual(
            CreateSerializer<Animal>(), CreatePojoSerializer<Animal>(("Id", IntSerializer.Instance)));
        // the same serializers, but for other fields
        Assert.NotEqual(
            CreatePojoSerializer<Animal<int, int>>(
                ("Extra1", IntSerializer.Instance), ("Extra2", IntSerializer.Instance)),
            CreatePojoSerializer<Animal<int, int>>(
                ("Extra2", IntSerializer.Instance), ("Extra1", IntSerializer.Instance)));
        Assert.False(serializer.Equals(CreateSerializer<Dog>()));
        Assert.False(serializer.Equals(null));
    }

    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Equal(
            "The number of fields (1) does not match the number of field serializers (0).",
            Assert.Throws<ArgumentException>(
                () => new PojoSerializer<Animal>([], [GetField<Animal>("Id")], new SerializerConfigImpl()))
                .Message);
        Assert.Equal(
            $"The field 'Id' of {typeof(Animal)} is of type System.Int32, but its serializer or comparator"
                + " is for System.Int64.",
            Assert.Throws<ArgumentException>(
                () => CreatePojoSerializer<Animal>(("Id", LongSerializer.Instance))).Message);
        Assert.Throws<ArgumentException>(
            () => CreatePojoSerializer<Animal>(("Name", IntSerializer.Instance)));
        Assert.Equal(
            $"System.String is not a subclass of {typeof(Animal)}.",
            Assert.Throws<ArgumentException>(
                () => new PojoSubclassSerializer<Animal, string>(StringSerializer.Instance)).Message);
    }

    // --------------------------------------------------------------------------------------------
    //  Subclasses
    // --------------------------------------------------------------------------------------------

    /// <summary>A subclass can have a field of the type of the POJO, even if it is registered. PORT NOTE:
    /// Java uses Kryo for such a field.</summary>
    [Fact]
    public void TestSubclassWithFieldOfTheSameType()
    {
        var parrot = new Parrot
        {
            Id = 1,
            Friend = new Parrot { Id = 2, Friend = new Cat { Id = 3, Owner = new Owner { Name = "a" } } },
        };

        foreach (Type[] registeredSubclasses in new Type[][]
        {
            [], [typeof(Cat)], [typeof(Parrot)], [typeof(Cat), typeof(Parrot)],
        })
        {
            PojoSerializer<Animal> serializer = CreateSerializer<Animal>(registeredSubclasses);
            byte[] data = Write(serializer, parrot);
            TypeSerializerSnapshot<Animal> snapshot = WriteAndReadSnapshot(serializer);
            TypeSerializerSchemaCompatibility<Animal> result =
                CreateSerializer<Animal>(registeredSubclasses)
                    .SnapshotConfiguration()
                    .ResolveSchemaCompatibility(snapshot);
            Assert.True(result.IsCompatibleWithReconfiguredSerializer());

            foreach (TypeSerializer<Animal> reader in new[]
            {
                serializer, CreateSerializer<Animal>(registeredSubclasses), snapshot.RestoreSerializer(),
                result.GetReconfiguredSerializer(),
            })
            {
                var copy = Assert.IsType<Parrot>(Read(reader, data));
                Assert.Equal(data, Write(reader, copy));
                Assert.Equal(data, Write(reader, reader.Copy(copy)));
                Assert.Equal("a", ((Cat)((Parrot)copy.Friend!).Friend!).Owner!.Name);
            }
        }
    }

    /// <summary>PORT NOTE: Java fails with a <c>StackOverflowError</c> if both subclasses are
    /// registered.</summary>
    [Fact]
    public void TestSubclassesThatContainEachOther()
    {
        PojoSerializer<Animal> serializer = CreateSerializer<Animal>(typeof(Horse), typeof(Rider));
        var horse = new Horse { Id = 1, Owner = new Rider { Horse = new Horse { Id = 2 } } };

        byte[] data = Write(serializer, horse);
        Assert.Equal(2, ((Rider)((Horse)Read(serializer, data)).Owner!).Horse!.Id);
        Assert.Equal(data, Write(WriteAndReadSnapshot(serializer).RestoreSerializer(), horse));
    }

    /// <summary>The configuration also applies to the serializers that are created when the first object
    /// of a subclass is written.</summary>
    [Fact]
    public void TestConfigurationOfSubclassSerializers()
    {
        var cat = new Cat { Id = 1, Owner = new Rider() };
        byte[] expected = Write(CreateSerializer<Animal>(typeof(Rider)), cat);
        Assert.NotEqual(expected, Write(CreateSerializer<Animal>(), cat));

        Assert.Equal(expected, Write(CreateSerializer<Animal>(typeof(Rider)).Duplicate(), cat));

        // the old serializer can know the subclass already
        foreach (Type knownSubclass in new[] { typeof(Dog), typeof(Cat) })
        {
            PojoSerializer<Animal> oldSerializer = CreateSerializer<Animal>();
            oldSerializer.GetSubclassSerializer(knownSubclass);
            TypeSerializerSchemaCompatibility<Animal> result = CreateSerializer<Animal>(typeof(Rider))
                .SnapshotConfiguration()
                .ResolveSchemaCompatibility(WriteAndReadSnapshot(oldSerializer));

            Assert.True(result.IsCompatibleWithReconfiguredSerializer());
            Assert.Equal(expected, Write(result.GetReconfiguredSerializer(), cat));
        }
    }

    /// <summary>PORT NOTE: Java cannot read the objects of more than 128 registered
    /// subclasses.</summary>
    [Fact]
    public void TestManyRegisteredSubclasses()
    {
        Type[] arguments =
        [
            typeof(sbyte), typeof(short), typeof(int), typeof(long), typeof(float), typeof(double),
            typeof(bool), typeof(char), typeof(string), typeof(Owner), typeof(Tuple1<int>),
            typeof(Tuple1<long>), typeof(Tuple1<string>), typeof(Tuple1<bool>), typeof(Tuple1<char>),
            typeof(Tuple1<short>), typeof(Tuple1<sbyte>),
        ];
        Type[] subclasses = arguments
            .SelectMany(a => arguments.Select(b => typeof(Animal<,>).MakeGenericType(a, b)))
            .ToArray();
        PojoSerializer<Animal> serializer = CreateSerializer<Animal>(subclasses[..256]);

        foreach (int tag in new[] { 0, 127, 128, 255 })
        {
            var animal = (Animal)Activator.CreateInstance(subclasses[tag])!;
            byte[] data = Write(serializer, animal);
            Assert.Equal([8, (byte)tag], data[..2]);
            Assert.IsType(subclasses[tag], Read(serializer, data));
            Assert.Equal(data, Copy(serializer, data));
        }

        Assert.Equal(
            $"257 subclasses of {typeof(Animal)} are registered, but at most 256 are possible.",
            Assert.Throws<ArgumentException>(() => CreateSerializer<Animal>(subclasses[..257])).Message);
    }

    /// <summary>A serializer that contains one of a POJO also has to find the subclasses of the POJO
    /// again.</summary>
    [Fact]
    public void TestPojoInTuple()
    {
        TypeInformation<Tuple2<int, Animal>> typeInfo = TypeInformation.Of<Tuple2<int, Animal>>();
        TypeSerializer<Tuple2<int, Animal>> serializer =
            typeInfo.CreateSerializer(new SerializerConfigImpl());
        byte[] data = Write(serializer, new(1, new Dog { Id = 2, Barks = true }));
        TypeSerializerSnapshot<Tuple2<int, Animal>> snapshot = WriteAndReadSnapshot(serializer);

        TypeSerializerSchemaCompatibility<Tuple2<int, Animal>> result = typeInfo
            .CreateSerializer(new SerializerConfigImpl())
            .SnapshotConfiguration()
            .ResolveSchemaCompatibility(snapshot);
        Assert.True(result.IsCompatibleWithReconfiguredSerializer());

        foreach (TypeSerializer<Tuple2<int, Animal>> newSerializer in new[]
        {
            snapshot.RestoreSerializer(), result.GetReconfiguredSerializer(),
        })
        {
            Tuple2<int, Animal> tuple = Read(newSerializer, data);
            Assert.True(Assert.IsType<Dog>(tuple.F1).Barks);
            Assert.Equal(data, Write(newSerializer, tuple));
        }
    }

    /// <summary>A subclass has to be a POJO, too. PORT NOTE: Java uses Kryo for other
    /// subclasses.</summary>
    [Fact]
    public void TestSubclassThatIsNoPojo()
    {
        PojoSerializer<Animal> serializer = CreateSerializer<Animal>();
        var bird = new Bird(3);

        var exception = Assert.Throws<InvalidTypesException>(() => Write(serializer, bird));
        Assert.Contains($"type '{typeof(Bird)}': It cannot be used as a POJO, because", exception.Message);
        Assert.Throws<InvalidTypesException>(() => serializer.Copy(bird));
        Assert.Throws<InvalidTypesException>(() => CreateSerializer<Animal>(typeof(Bird)));
    }

    // --------------------------------------------------------------------------------------------
    //  Utilities
    // --------------------------------------------------------------------------------------------

    private static PojoSerializer<T> CreateSerializer<T>(params Type[] registeredSubclasses)
        where T : class
    {
        var config = new SerializerConfigImpl();
        Array.ForEach(registeredSubclasses, config.RegisterPojoType);
        return Assert.IsType<PojoSerializer<T>>(TypeInformation.Of<T>().CreateSerializer(config));
    }

    private static PojoSerializer<T> CreatePojoSerializer<T>(
        params (string Name, TypeSerializer Serializer)[] fields)
        where T : class =>
        new(
            Array.ConvertAll(fields, field => field.Serializer),
            Array.ConvertAll(fields, field => GetField<T>(field.Name)),
            new SerializerConfigImpl());

    private static FieldInfo GetField<T>(string name) => TypeExtractor.GetDeclaredField(typeof(T), name)!;

    // User code class for testing the serializer
    public class TestUserClass
    {
        public int Dumm1;

        public string? Dumm2 { get; set; }

        public double Dumm3;
        public Tuple3<int, int, int>? Dumm4;
        public long? Dumm5;

        public NestedTestUserClass? NestedClass { get; set; }

        public override bool Equals(object? obj) =>
            obj is TestUserClass other
                && GetType() == other.GetType()
                && (Dumm1, Dumm2, Dumm3, Dumm4, Dumm5, NestedClass)
                    .Equals((other.Dumm1, other.Dumm2, other.Dumm3, other.Dumm4, other.Dumm5,
                        other.NestedClass));

        public override int GetHashCode() => Dumm1;
    }

    public class NestedTestUserClass
    {
        public int Dumm1 { get; set; }

        public string? Dumm2;
        public double Dumm3;
        public Tuple3<int, int, int>? Dumm4;

        public override bool Equals(object? obj) =>
            obj is NestedTestUserClass other
                && (Dumm1, Dumm2, Dumm3, Dumm4).Equals((other.Dumm1, other.Dumm2, other.Dumm3, other.Dumm4));

        public override int GetHashCode() => Dumm1;
    }

    public class SubTestUserClassA : TestUserClass
    {
        public int SubDumm1;
        public string? SubDumm2;
    }

    public class SubTestUserClassB : TestUserClass
    {
        public double? SubDumm1;
        public float SubDumm2;
    }

    public class OtherSubTestUserClass : TestUserClass;

    public class Animal
    {
        public int Id;

        public string? Name { get; set; }
    }

    public class Animal<T1, T2> : Animal
    {
        public T1? Extra1;
        public T2? Extra2;
    }

    public class Cat : Animal
    {
        public Owner? Owner;
    }

    public class Dog : Animal
    {
        public bool Barks;
    }

    public class Parrot : Animal
    {
        public Animal? Friend;
    }

    public class Horse : Animal
    {
        public Owner? Owner;
    }

    public class Rider : Owner
    {
        public Animal? Horse;
    }

    public class Bird(int id) : Animal
    {
        public int Wings = id;
    }

    public class Owner
    {
        public string? Name;
    }

    public class PojoWithSharedValue
    {
        public static readonly Owner SharedOwner = new() { Name = "shared" };

        public Owner? Owner = SharedOwner;
    }

    public class PojoWithStrictProperty
    {
        private int _id = 5;

        public int Id
        {
            get => _id == 0 ? 0 : throw new NotSupportedException();
            set => _id = value == 0 ? 0 : throw new NotSupportedException();
        }
    }
}
