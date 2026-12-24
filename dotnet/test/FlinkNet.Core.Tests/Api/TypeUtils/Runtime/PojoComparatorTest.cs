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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.ComparatorTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A test for the <see cref="PojoComparator{T}"/>. The Java test only consists of the tests of
/// the base class.</summary>
public class PojoComparatorTest : ComparatorTestBase<PojoContainingTuple>
{
    protected override TypeComparator<PojoContainingTuple> CreateComparator(bool ascending) =>
        CreateComparator<PojoContainingTuple>(("TheTuple.*", ascending));

    protected override TypeSerializer<PojoContainingTuple> CreateSerializer() =>
        CreateSerializer<PojoContainingTuple>();

    protected override PojoContainingTuple[] GetSortedTestData() =>
    [
        new(1, 1L, 1L),
        new(2, 2L, 2L),
        new(8519, 85190L, 85190L),
        new(8520, 85191L, 85191L),
    ];

    private static TypeSerializer<T> CreateSerializer<T>() =>
        TypeInformation.Of<T>().CreateSerializer(new SerializerConfigImpl());

    private static IDataInputView Serialize<T>(T record) =>
        new DataInputDeserializer(SerializerTestUtils.Write(CreateSerializer<T>(), record));

    // ------------------------------------------------------------------------
    //  Key fields
    // ------------------------------------------------------------------------

    /// <summary>Checks that all operations agree on the order of two records.</summary>
    private static void AssertOrder<T>(
        int expected, T first, T second, params (string Expression, bool Ascending)[] keys)
    {
        TypeComparator<T> comparator = CreateComparator<T>(keys);
        TypeComparator<T> secondComparator = comparator.Duplicate();
        comparator.SetReference(first);
        secondComparator.SetReference(second);

        Assert.Equal(expected, Math.Sign(comparator.Compare(first, second)));
        Assert.Equal(-expected, Math.Sign(comparator.Compare(second, first)));
        Assert.Equal(expected, Math.Sign(comparator.CompareSerialized(Serialize(first), Serialize(second))));
        Assert.Equal(expected, Math.Sign(secondComparator.CompareToReference(comparator)));
        Assert.Equal(expected == 0, comparator.EqualToReference(second));
        Assert.Equal(expected == 0, comparator.Hash(first) == comparator.Hash(second));
    }

    /// <summary>Changes one field after the other: it must only matter if it is the key.</summary>
    [Fact]
    public void TestKeyFields()
    {
        var changes = new Dictionary<string, Action<Order>>
        {
            ["Id"] = order => order.Id = 9,
            ["Name"] = order => order.Name = "z",
            ["Count"] = order => order.Count = 9,
            ["Amount"] = order => order.Amount!.SetValue(9),
            ["Customer.Country"] = order => order.Customer!.Country = "z",
            ["Customer.Age"] = order => order.Customer!.Age = 9,
            ["Position.f0"] = order => order.Position!.F0 = 9,
            ["Position.f1.Country"] = order => order.Position!.F1!.Country = "z",
            ["Position.f1.Age"] = order => order.Position!.F1!.Age = 9,
        };
        Assert.Equal(changes.Count, TypeInformation.Of<Order>().TotalFields);

        foreach ((string changedField, Action<Order> change) in changes)
        {
            Order larger = CreateOrder();
            change(larger);
            foreach (string key in changes.Keys)
            {
                int expected = key == changedField ? -1 : 0;
                AssertOrder(expected, CreateOrder(), larger, (key, true));
                AssertOrder(-expected, CreateOrder(), larger, (key, false));
            }
        }
    }

    /// <summary>The keys decide in the given order. The fields of a POJO are sorted by name.</summary>
    [Fact]
    public void TestOrderOfKeys()
    {
        var first = new Customer { Country = "b", Age = 1 };
        var second = new Customer { Country = "a", Age = 2 };

        AssertOrder(-1, first, second, ("Age", true), ("Country", true));
        AssertOrder(1, first, second, ("Country", true), ("Age", true));
        AssertOrder(1, first, second, ("Age", false), ("Country", true));
        AssertOrder(-1, first, second, ("Country", false), ("Age", true));

        // the second key only decides if the first one is equal
        first.Age = 2;
        AssertOrder(1, first, second, ("Age", true), ("Country", true));
        AssertOrder(-1, first, second, ("Age", true), ("Country", false));
    }

    /// <summary>The key is in a base class, and the records are of different subclasses.</summary>
    [Fact]
    public void TestSubclasses()
    {
        Order order = CreateOrder();
        var special = new SpecialOrder { Id = 2, Discount = 0.5 };
        var special2 = new SpecialOrder { Id = 2, Discount = 0.1 };

        AssertOrder(-1, order, special, ("Id", true));
        AssertOrder(1, special, order, ("Id", true));
        AssertOrder(0, special, special2, ("Id", true));
        AssertOrder(1, special, special2, ("Discount", true), ("Id", true));
    }

    /// <summary>The comparator reads what a serializer with the same configuration has written: a registered
    /// subclass is a number instead of its name.</summary>
    [Fact]
    public void TestRegisteredSubclass()
    {
        var config = new ExecutionConfig();
        ((SerializerConfigImpl)config.SerializerConfig).RegisterPojoType(typeof(SpecialOrder));
        var info = (PojoTypeInfo<Order>)TypeInformation.Of<Order>();
        TypeSerializer<Order> serializer = info.CreateSerializer(config.SerializerConfig);
        TypeComparator<Order> comparator =
            info.CreateComparator([info.GetFlatFields("Id").Single().Position], [true], 0, config);

        Assert.True(comparator.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.True(comparator.Duplicate().CompareSerialized(Input(2), Input(1)) > 0);

        IDataInputView Input(int id) =>
            new DataInputDeserializer(SerializerTestUtils.Write(serializer, new SpecialOrder { Id = id }));
    }

    [Fact]
    public void TestRecords()
    {
        var first = new Product(1, "a") { Price = 2.5 };

        AssertOrder(-1, first, new Product(2, "a") { Price = 2.5 }, ("Name", true), ("Id", true));
        AssertOrder(1, first, new Product(1, "a") { Price = 1.5 }, ("Id", true), ("Price", true));
        AssertOrder(0, first, new Product(1, "b") { Price = 2.5 }, ("Id", true), ("Price", true));
    }

    /// <summary>A comparator reads all serialized records into the same objects, so nothing of one record
    /// may be left in the next one.</summary>
    [Fact]
    public void TestCompareDifferentSerializedRecords()
    {
        TypeComparator<Order> comparator = CreateComparator<Order>("Name", "Id");
        Order order = CreateOrder();
        var withoutOtherFields = new Order { Id = 2, Name = "b" };
        var special = new SpecialOrder { Id = 2, Name = "b", Discount = 0.5 };

        AssertComparison(-1, order, withoutOtherFields);
        AssertComparison(1, withoutOtherFields, order);
        AssertComparison(0, withoutOtherFields, special);
        AssertComparison(0, special, withoutOtherFields);
        AssertComparison(-1, order, special);
        AssertComparison(0, order, order);

        var exception = Assert.Throws<NullKeyFieldException>(
            () => comparator.CompareSerialized(Serialize<Order>(special), Serialize(new Order { Id = 2 })));
        Assert.StartsWith("Field 'Name' of ", exception.Message);
        AssertComparison(0, special, special);

        void AssertComparison(int expected, Order first, Order second) =>
            Assert.Equal(
                expected, Math.Sign(comparator.CompareSerialized(Serialize(first), Serialize(second))));
    }

    // ------------------------------------------------------------------------
    //  Records without the key
    // ------------------------------------------------------------------------

    [Fact]
    public void TestNullKey()
    {
        AssertNullKey("Name", typeof(Order), "Name", order => order.Name = null);
        AssertNullKey("Count", typeof(Order), "Count", order => order.Count = null);
        AssertNullKey("Amount", typeof(Order), "Amount", order => order.Amount = null);
        AssertNullKey("Customer.Age", typeof(Order), "Customer", order => order.Customer = null);
        AssertNullKey("Position.f0", typeof(Order), "Position", order => order.Position = null);
        // the field in the nested POJO is reported if that POJO has a null key
        AssertNullKey(
            "Customer.Country", typeof(Customer), "Country", order => order.Customer!.Country = null);

        // the class that declares the field is reported
        TypeComparator<SpecialOrder> inheritedKey = CreateComparator<SpecialOrder>("Name");
        Assert.Equal(
            $"Field 'Name' of {typeof(Order)} is null, but expected to hold a key.",
            Assert.Throws<NullKeyFieldException>(() => inheritedKey.Hash(new SpecialOrder())).Message);

        static void AssertNullKey(string key, Type type, string field, Action<Order> setNull)
        {
            TypeComparator<Order> comparator = CreateComparator<Order>("Id", key);
            Order record = CreateOrder();
            setNull(record);

            AssertErrors(
                $"Field '{field}' of {type} is null, but expected to hold a key.", comparator, record);

            // the field does not matter if an earlier key decides
            Assert.True(comparator.Compare(record, new Order { Id = 2 }) < 0);
        }
    }

    [Fact]
    public void TestNullRecord()
    {
        TypeComparator<Order> comparator = CreateComparator<Order>("Name", "Id");
        string message = $"Unable to access field 'Name' of {typeof(Order)} on object null.";

        AssertErrors(message, comparator, null!);
        Assert.Equal(
            message,
            Assert.Throws<NullKeyFieldException>(
                () => comparator.ExtractKeys(null!, new object[2], 0)).Message);
    }

    private static void AssertErrors(string message, TypeComparator<Order> comparator, Order record)
    {
        Order valid = CreateOrder();
        comparator.SetReference(valid);
        MemorySegment target = MemorySegmentFactory.AllocateUnpooledSegment(32);
        Action[] operations =
        [
            () => comparator.Hash(record),
            () => comparator.EqualToReference(record),
            () => comparator.Compare(valid, record),
            () => comparator.Compare(record, valid),
            () => comparator.CompareSerialized(Serialize(valid), Serialize(record)),
            () => comparator.CompareSerialized(Serialize(record), Serialize(valid)),
            () => comparator.PutNormalizedKey(record, target, 0, 32),
            () => comparator.SetReference(record),
        ];
        foreach (Action operation in operations)
        {
            Assert.Equal(message, Assert.Throws<NullKeyFieldException>(operation).Message);
        }
    }

    // ------------------------------------------------------------------------
    //  Normalized keys and key extraction
    // ------------------------------------------------------------------------

    [Fact]
    public void TestNormalizedKey()
    {
        TypeComparator<Order> comparator = CreateComparator<Order>("Customer.Age", "Id", "Name");
        byte[] buffer = new byte[12];
        comparator.PutNormalizedKey(CreateOrder(), MemorySegmentFactory.Wrap(buffer), 1, 9);

        // the string "a" follows the numbers 3 and 1
        Assert.Equal("008000000380000001610000", Convert.ToHexString(buffer));
        Assert.True(comparator.IsNormalizedKeyPrefixOnly(9));
        Assert.False(CreateComparator<Order>("Customer.Age", "Id").IsNormalizedKeyPrefixOnly(8));
    }

    /// <summary>Unlike all other operations, the extraction accepts null keys. It is still an error if the
    /// nested POJO that contains the key is null.</summary>
    [Fact]
    public void TestExtractKeys()
    {
        TypeComparator<Order> comparator =
            CreateComparator<Order>("Count", "Position.f1.*", "Name", "Id");
        object?[] keys = new object?[6];

        Assert.Equal(5, comparator.ExtractKeys(CreateOrder(), keys, 1));
        Assert.Equal([null, 2, 5, "c", "a", 1], keys);
        Assert.Equal(5, comparator.GetFlatComparators().Length);

        Order withNulls = CreateOrder();
        withNulls.Count = null;
        withNulls.Name = null;
        withNulls.Position!.F1!.Country = null;
        Assert.Equal(5, comparator.ExtractKeys(withNulls, keys, 0));
        Assert.Equal([null, 5, null, null, 1, 1], keys);

        TypeComparator<Order> nestedKey = CreateComparator<Order>("Customer.Age");
        Assert.Equal(
            $"Unable to access field 'Age' of {typeof(Customer)} on object null.",
            Assert.Throws<NullKeyFieldException>(
                () => nestedKey.ExtractKeys(new Order(), keys, 0)).Message);
    }

    // ------------------------------------------------------------------------
    //  Serializer and arguments
    // ------------------------------------------------------------------------

    /// <summary>Sorting compares many serialized records, so the comparator always reads them into the same
    /// objects. A duplicate can be used by another thread, so it has its own serializer.</summary>
    [Fact]
    public void TestCompareSerializedReusesObjects()
    {
        var serializer = new RecordingSerializer<Order>((order, number) => order.Id = number);
        var comparator = new PojoComparator<Order>(
            [TypeExtractor.GetDeclaredField(typeof(Order), "Id")!], [new IntComparator(true)], serializer);

        Assert.True(comparator.CompareSerialized(Input(1), Input(2)) < 0);
        Assert.True(comparator.CompareSerialized(Input(3), Input(2)) > 0);
        Assert.Equal(["new", "new", "reuse", "reuse"], serializer.Calls);

        // a null cannot be reused
        serializer.Calls.Clear();
        Assert.Throws<NullKeyFieldException>(() => comparator.CompareSerialized(Input(0), Input(2)));
        Assert.Throws<NullKeyFieldException>(() => comparator.CompareSerialized(Input(1), Input(0)));
        Assert.Equal(0, comparator.CompareSerialized(Input(1), Input(1)));
        Assert.Equal(["reuse", "reuse", "new", "reuse", "reuse", "new"], serializer.Calls);

        serializer.Calls.Clear();
        Assert.True(comparator.Duplicate().CompareSerialized(Input(1), Input(2)) < 0);
        Assert.Empty(serializer.Calls);

        static IDataInputView Input(byte number) => new DataInputDeserializer([0, 0, 0, number]);
    }

    [Fact]
    public void TestInvalidArguments()
    {
        TypeSerializer<Order> serializer = CreateSerializer<Order>();
        Assert.Equal(
            "The number of key fields (0) does not match the number of comparators (1).",
            Assert.Throws<ArgumentException>(
                () => new PojoComparator<Order>([], [new IntComparator(true)], serializer)).Message);
        Assert.Equal(
            $"The field 'Id' of {typeof(Order)} is of type System.Int32, but its serializer or comparator is"
                + " for System.Int64.",
            Assert.Throws<ArgumentException>(
                () => new PojoComparator<Order>(
                    [TypeExtractor.GetDeclaredField(typeof(Order), "Id")!],
                    [new LongComparator(true)],
                    serializer)).Message);
    }

    // ------------------------------------------------------------------------

    private static Order CreateOrder() =>
        new()
        {
            Id = 1,
            Name = "a",
            Count = 2,
            Amount = new LongValue(3),
            Customer = new() { Country = "b", Age = 3 },
            Position = new(4, new() { Country = "c", Age = 5 }),
        };

    public class Order
    {
        private int? _count;

        public int Id;

        public string? Name { get; set; }

        public int? Count
        {
            get => _count;
            set => _count = value;
        }

        public LongValue? Amount { get; set; }

        public Customer? Customer { get; set; }

        public Tuple2<int, Customer>? Position;
    }

    public class SpecialOrder : Order
    {
        public double Discount { get; set; }
    }

    public class Customer
    {
        public string? Country { get; set; }

        public int Age;
    }

    public record Product(int Id, string Name)
    {
        public double Price { get; init; }
    }
}
