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

using FlinkNet.Api.Common.Operators;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.ComparatorTestUtils;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A test for the <see cref="PojoSerializer{T}"/> with records, and with other classes whose
/// fields can only be set when the object is created.</summary>
public class PojoRecordSerializerTest : SerializerTestBase<PojoRecordSerializerTest.TestUserClass>
{
    protected override TypeSerializer<TestUserClass> CreateSerializer() =>
        CreateSerializer<TestUserClass>();

    protected override bool AllowNullInstances => true;

    protected override int ExpectedLength => -1;

    protected override TestUserClass[] GetTestData() =>
    [
        new(1870523041, "foo", 0.37, 1766448000000L, new() { Dumm1 = -5, Dumm2 = "foo@boo", Dumm3 = 1.5 }),
        new(-1870523041, "bar", double.NaN, null, new() { Dumm1 = 5, Dumm2 = "bar@bas", Dumm3 = -1.5 }),
        new(7, null, -0.0, null, null),
        new(8, "bar", 0.5, 0, new()),
    ];

    /// <summary>This tests if the hashes returned by the pojo and tuple comparators are the
    /// same.</summary>
    [Fact]
    public void TestTuplePojoTestEquality()
    {
        var record = new TestUserClass(0, "abc", 3d, null, new() { Dumm1 = 1, Dumm2 = "haha", Dumm3 = 4d });

        // test with a simple, string-key first.
        Assert.Equal(
            CreateComparator<Tuple1<string>>("f0").Hash(new("haha")),
            CreateComparator<TestUserClass>("NestedClass.Dumm2").Hash(record));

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
                .Hash(record));
    }

    [Fact]
    public void TestCreateInstance()
    {
        Assert.Null(CreateSerializer<TestUserClass>().CreateInstance());

        // this record has a constructor without parameters
        Assert.Equal(
            new RecordWithSetters { Id = 0, Name = "" },
            CreateSerializer<RecordWithSetters>().CreateInstance());
    }

    /// <summary>The object itself cannot be reused, but the values of its fields can.</summary>
    [Fact]
    public void TestReuse()
    {
        PojoSerializer<TestUserClass> serializer = CreateSerializer<TestUserClass>();
        var record = new TestUserClass(1, "a", 1.5, 2, new() { Dumm1 = 3 });
        byte[] data = Write(serializer, record);

        AssertReuse(reuse => serializer.Copy(record, reuse));
        AssertReuse(reuse => Read(serializer, data, reuse));

        void AssertReuse(Func<TestUserClass, TestUserClass> read)
        {
            var reuse = new TestUserClass(9, "b", 2.5, null, new());
            TestUserClass result = read(reuse);
            Assert.Equal(record, result);
            Assert.NotSame(reuse, result);
            Assert.Same(reuse.NestedClass, result.NestedClass);
            Assert.NotSame(record.NestedClass, result.NestedClass);
            Assert.Equal((9, "b", 2.5), (reuse.Dumm1, reuse.Dumm2, reuse.Dumm3));

            // there is nothing to reuse
            Assert.Equal(record, read(new TestUserClass(9, "b", 2.5, null, null)));
        }
    }

    /// <summary>A property that is not a parameter of the constructor is set afterwards.</summary>
    [Fact]
    public void TestAdditionalProperties()
    {
        AssertRoundTrip(new RecordWithProperties(1, "a") { Extra = 2, Count = 3 });
        AssertRoundTrip(new RecordWithProperties(0, null) { Extra = null, Count = 0 });
        AssertRoundTrip(new Subrecord(1, "a", 1.5) { Extra = 2, Count = 3 });
        AssertRoundTrip(new RecordWithSetters { Id = 1, Name = "a" });
        AssertRoundTrip(new RecordWithInitProperties { Id = 1, Name = "a" });
    }

    /// <summary>The constructor gets a list, although one of the parameters is of type
    /// <c>IEnumerable</c>, and the serializer creates an <c>IDictionary</c>.</summary>
    [Fact]
    public void TestCollections()
    {
        PojoSerializer<RecordWithCollections> serializer = CreateSerializer<RecordWithCollections>();
        var record = new RecordWithCollections(["a", null], new HashSet<int> { 1, 2 }, new() { ["b"] = 3 })
        {
            Set = new SortedSet<int> { 4, 5 },
        };
        byte[] data = Write(serializer, record);

        AssertCopy(Read(serializer, data));
        AssertCopy(Read(serializer, data, new(null, null, null)));
        AssertCopy(serializer.Copy(record));
        AssertCopy(serializer.Copy(record, record));
        AssertRoundTrip(new RecordWithCollections(null, null, null));

        void AssertCopy(RecordWithCollections copy)
        {
            Assert.Equal(["a", null], copy.List);
            Assert.NotSame(record.List, copy.List);
            Assert.Equal([1, 2], Assert.IsType<List<int>>(copy.Enumerable));
            Assert.Equal(new() { ["b"] = 3 }, copy.Dictionary);
            Assert.NotSame(record.Dictionary, copy.Dictionary);
            Assert.Equal(new HashSet<int> { 4, 5 }, Assert.IsType<HashSet<int>>(copy.Set));
        }
    }

    [Fact]
    public void TestSubrecords()
    {
        PojoSerializer<AbstractRecord> serializer = CreateSerializer<AbstractRecord>(typeof(ConcreteRecord1));

        foreach (AbstractRecord record in new AbstractRecord[]
        {
            new ConcreteRecord1(1, "a"), new ConcreteRecord2 { Id = 2, Factor = 1.5 },
        })
        {
            byte[] data = Write(serializer, record);
            Assert.Equal(record, Read(serializer, data));
            Assert.Equal(record, Read(serializer, data, new ConcreteRecord1(3, "b")));
            Assert.Equal(record, serializer.Copy(record));
            Assert.Equal(data, Copy(serializer, data));
        }
    }

    /// <summary>Of several constructors, the one with the most properties is used. Others are ignored,
    /// in particular the one that copies a record.</summary>
    [Fact]
    public void TestRecordWithSeveralConstructors()
    {
        AssertRoundTrip(new RecordWithSeveralConstructors(1, "a", 2));

        Assert.Equal(
            ["Id", "Name", "Extra"],
            PojoFieldUtils.GetConstructor(typeof(RecordWithSeveralConstructors))!
                .GetParameters()
                .Select(parameter => parameter.Name));
    }

    /// <summary>The constructor can check the values, and compute others from them.</summary>
    [Fact]
    public void TestConstructorIsCalled()
    {
        PojoSerializer<RecordWithCheck> serializer = CreateSerializer<RecordWithCheck>();
        byte[] data = Write(serializer, new RecordWithCheck(3));

        Assert.Equal(6, Read(serializer, data).Double);
        data[^1] = 0;
        Assert.Throws<ArgumentOutOfRangeException>(() => Read(serializer, data));
    }

    [Fact]
    public void TestNullForParameterThatCannotBeNull()
    {
        PojoSerializer<RecordWithCheck> serializer = CreateSerializer<RecordWithCheck>();

        var exception = Assert.Throws<IOException>(() => Read(serializer, [2, 1]));
        Assert.StartsWith("The serialized POJO contains null for the field 'Id' of ", exception.Message);
    }

    // --------------------------------------------------------------------------------------------
    //  Classes with fields that can only be set by the constructor or an initializer
    // --------------------------------------------------------------------------------------------

    /// <summary>PORT NOTE: Java reuses such objects, and changes their <c>final</c> fields.</summary>
    [Fact]
    public void TestInitOnlyFields()
    {
        PojoSerializer<PojoWithInitOnlyFields> serializer = CreateSerializer<PojoWithInitOnlyFields>();
        var record = new PojoWithInitOnlyFields(1) { Name = "a", Nested = new() { Dumm1 = 2 }, Count = 3 };
        byte[] data = Write(serializer, record);

        AssertRead(_ => Read(serializer, data));
        AssertRead(_ => serializer.Copy(record));
        AssertRead(reuse => Read(serializer, data, reuse));
        AssertRead(reuse => serializer.Copy(record, reuse));

        // only the nested object is reused
        var reuse = new PojoWithInitOnlyFields(9) { Nested = new() };
        Assert.Same(reuse.Nested, Read(serializer, data, reuse).Nested);

        void AssertRead(Func<PojoWithInitOnlyFields, PojoWithInitOnlyFields> read)
        {
            var reuse = new PojoWithInitOnlyFields(9) { Name = "b", Count = 8 };
            PojoWithInitOnlyFields result = read(reuse);
            Assert.NotSame(reuse, result);
            Assert.Equal((1, "a", 3), (result.Id, result.Name, result.Count));
            Assert.Equal(record.Nested, result.Nested);
            Assert.NotSame(record.Nested, result.Nested);
            Assert.Equal((9, "b", 8, null), (reuse.Id, reuse.Name, reuse.Count, reuse.Nested));
        }
    }

    [Fact]
    public void TestCreateInstanceWithInitOnlyFields()
    {
        PojoWithInitOnlyFields instance = CreateSerializer<PojoWithInitOnlyFields>().CreateInstance();
        Assert.Equal(0, instance.Id);
        Assert.Equal("", instance.Name);
        Assert.NotNull(instance.Nested);
    }

    // --------------------------------------------------------------------------------------------

    private static PojoSerializer<T> CreateSerializer<T>(params Type[] registeredSubclasses)
        where T : class
    {
        var config = new SerializerConfigImpl();
        Array.ForEach(registeredSubclasses, config.RegisterPojoType);
        return Assert.IsType<PojoSerializer<T>>(TypeInformation.Of<T>().CreateSerializer(config));
    }

    private static void AssertRoundTrip<T>(T record)
        where T : class
    {
        PojoSerializer<T> serializer = CreateSerializer<T>();
        byte[] data = Write(serializer, record);
        Assert.Equal(record, Read(serializer, data));
        Assert.Equal(record, serializer.Copy(record));
        Assert.NotSame(record, serializer.Copy(record));
        Assert.Equal(record, serializer.Copy(record, Read(serializer, data)));
        Assert.Equal(data, Copy(serializer, data));
    }

    // User code class for testing the serializer
    public record TestUserClass(
        int Dumm1, string? Dumm2, double Dumm3, long? Dumm5, NestedTestUserClass? NestedClass);

    public class NestedTestUserClass
    {
        public int Dumm1;
        public string? Dumm2;
        public double Dumm3;

        public override bool Equals(object? obj) =>
            obj is NestedTestUserClass other
                && (Dumm1, Dumm2, Dumm3).Equals((other.Dumm1, other.Dumm2, other.Dumm3));

        public override int GetHashCode() => Dumm1;
    }

    public record RecordWithProperties(int Id, string? Name)
    {
        public long? Extra { get; init; }

        public int Count { get; set; }
    }

    public record Subrecord(int Id, string? Name, double Factor) : RecordWithProperties(Id, Name);

    public record RecordWithCollections(
        List<string?>? List, IEnumerable<int>? Enumerable, Dictionary<string, int>? Dictionary)
    {
        public IReadOnlySet<int>? Set { get; init; }
    }

    public record RecordWithSetters
    {
        public int Id { get; set; }

        public string? Name { get; set; }
    }

    public record RecordWithInitProperties
    {
        public required int Id { get; init; }

        public string? Name { get; init; }
    }

    public abstract record AbstractRecord(int Id);

    public record ConcreteRecord1(int Id, string? Name) : AbstractRecord(Id);

    public record ConcreteRecord2() : AbstractRecord(0)
    {
        public double Factor { get; init; }
    }

    public record RecordWithSeveralConstructors(int Id, string? Name)
    {
        public RecordWithSeveralConstructors(int id)
            : this(id, null)
        {
        }

        public RecordWithSeveralConstructors(int Id, string? Name, int Extra)
            : this(Id, Name) => this.Extra = Extra;

        public RecordWithSeveralConstructors(int Id, string? Name, int Extra, bool other)
            : this(Id, Name) => throw new NotSupportedException();

        // the last parameter has the name of a property, but another type
        public RecordWithSeveralConstructors(int Id, string? Name, int Extra, long Count)
            : this(Id, Name) => throw new NotSupportedException();

        public int Extra { get; }

        public int Count { get; set; }
    }

    public record RecordWithCheck(int Id)
    {
        public int Id { get; } = Id > 0 ? Id : throw new ArgumentOutOfRangeException(nameof(Id));

        [field: NonSerialized]
        public int Double { get; } = 2 * Id;
    }

    public class PojoWithInitOnlyFields
    {
        public readonly int Id;

        public PojoWithInitOnlyFields()
            : this(5)
        {
        }

        public PojoWithInitOnlyFields(int id) => Id = id;

        public string? Name { get; init; }

        public NestedTestUserClass? Nested { get; init; }

        public int Count { get; set; }
    }
}
