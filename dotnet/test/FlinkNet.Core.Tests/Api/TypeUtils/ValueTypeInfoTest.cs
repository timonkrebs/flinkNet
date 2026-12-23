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
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils;

/// <summary>Test for <see cref="ValueTypeInfo{T}"/>.</summary>
public class ValueTypeInfoTest : TypeInformationTestBase
{
    private readonly ExecutionConfig _config = new();

    protected override TypeInformation[] GetTestData() =>
    [
        new ValueTypeInfo<TestClass>(),
        new ValueTypeInfo<AlternativeClass>(),
        new ValueTypeInfo<NamedIntValue>(),
        ValueTypeInfo.BooleanValueTypeInfo,
        ValueTypeInfo.ByteValueTypeInfo,
        ValueTypeInfo.CharValueTypeInfo,
        ValueTypeInfo.DoubleValueTypeInfo,
        ValueTypeInfo.FloatValueTypeInfo,
        ValueTypeInfo.IntValueTypeInfo,
        ValueTypeInfo.LongValueTypeInfo,
        ValueTypeInfo.NullValueTypeInfo,
        ValueTypeInfo.ShortValueTypeInfo,
        ValueTypeInfo.StringValueTypeInfo,
    ];

    [Fact]
    public void TestProperties()
    {
        var info = new ValueTypeInfo<Amount>();
        Assert.Equal(1, info.Arity);
        Assert.Equal(1, info.TotalFields);
        Assert.Equal(typeof(Amount), info.TypeClass);
        Assert.False(info.IsBasicType);
        Assert.False(info.IsBasicValueType);
        Assert.False(info.IsTupleType);
        Assert.True(info.IsKeyType);
        Assert.Equal("ValueType<Amount>", info.ToString());
        Assert.Equal(info, new ValueTypeInfo<Amount>());
        Assert.Equal(info.GetHashCode(), new ValueTypeInfo<Amount>().GetHashCode());
    }

    [Fact]
    public void TestBasicValues()
    {
        Check<BooleanValue, BooleanValueComparator>(
            ValueTypeInfo.BooleanValueTypeInfo, BooleanValueSerializer.Instance, new(false), new(true));
        Check<ByteValue, ByteValueComparator>(
            ValueTypeInfo.ByteValueTypeInfo, ByteValueSerializer.Instance, new(-1), new(1));
        Check<CharValue, CharValueComparator>(
            ValueTypeInfo.CharValueTypeInfo, CharValueSerializer.Instance, new('a'), new('b'));
        Check<DoubleValue, DoubleValueComparator>(
            ValueTypeInfo.DoubleValueTypeInfo, DoubleValueSerializer.Instance, new(-0.5), new(0.5));
        Check<FloatValue, FloatValueComparator>(
            ValueTypeInfo.FloatValueTypeInfo, FloatValueSerializer.Instance, new(-0.5f), new(0.5f));
        Check<IntValue, IntValueComparator>(
            ValueTypeInfo.IntValueTypeInfo, IntValueSerializer.Instance, new(-1), new(1));
        Check<LongValue, LongValueComparator>(
            ValueTypeInfo.LongValueTypeInfo, LongValueSerializer.Instance, new(-1), new(1));
        Check<ShortValue, ShortValueComparator>(
            ValueTypeInfo.ShortValueTypeInfo, ShortValueSerializer.Instance, new(-1), new(1));
        Check<StringValue, StringValueComparator>(
            ValueTypeInfo.StringValueTypeInfo, StringValueSerializer.Instance, new("a"), new("b"));

        void Check<T, TComparator>(
            ValueTypeInfo<T> info, TypeSerializer<T> serializer, T smaller, T larger)
            where T : class, IValue, new()
        {
            Assert.True(info.IsBasicValueType);
            Assert.False(info.IsBasicType);
            Assert.True(info.IsKeyType);
            // type information that the user creates is the same as the predefined one
            Assert.Equal(info, new ValueTypeInfo<T>());

            Assert.Same(serializer, info.CreateSerializer(_config.SerializerConfig));

            TypeComparator<T> ascending = info.CreateComparator(true, _config);
            Assert.IsType<TComparator>(ascending);
            Assert.True(ascending.Compare(smaller, larger) < 0);
            Assert.True(info.CreateComparator(false, _config).Compare(smaller, larger) > 0);
            // a comparator keeps the reference it compares with, so it must not be shared
            Assert.NotSame(ascending, info.CreateComparator(true, _config));
        }
    }

    /// <summary>All NullValues are equal, so one comparator is enough.</summary>
    [Fact]
    public void TestNullValue()
    {
        ValueTypeInfo<NullValue> info = ValueTypeInfo.NullValueTypeInfo;
        Assert.True(info.IsBasicValueType);
        Assert.True(info.IsKeyType);
        Assert.Same(NullValueSerializer.Instance, info.CreateSerializer(_config.SerializerConfig));
        Assert.Same(NullValueComparator.GetInstance(), info.CreateComparator(true, _config));
        Assert.Same(NullValueComparator.GetInstance(), info.CreateComparator(false, _config));
    }

    [Fact]
    public void TestCustomValue()
    {
        var info = new ValueTypeInfo<Amount>();
        TypeSerializer<Amount> serializer = info.CreateSerializer(_config.SerializerConfig);
        Assert.IsType<ValueSerializer<Amount>>(serializer);
        Assert.IsType<ValueComparator<Amount>>(info.CreateComparator(true, _config));
        CheckOrder(info, new Amount { Cents = 5 }, new Amount { Cents = 7 });

        Amount copy = WriteAndRead(serializer, new Amount { Cents = 1234 });
        Assert.Equal(1234, copy.Cents);
    }

    [Fact]
    public void TestCustomCopyableValue()
    {
        var info = new ValueTypeInfo<CopyableAmount>();
        TypeSerializer<CopyableAmount> serializer = info.CreateSerializer(_config.SerializerConfig);
        Assert.IsType<CopyableValueSerializer<CopyableAmount>>(serializer);
        Assert.IsType<CopyableValueComparator<CopyableAmount>>(info.CreateComparator(true, _config));
        CheckOrder(info, new CopyableAmount { Cents = 5 }, new CopyableAmount { Cents = 7 });

        CopyableAmount copy = WriteAndRead(serializer, new CopyableAmount { Cents = 1234 });
        Assert.Equal(1234, copy.Cents);
    }

    [Fact]
    public void TestValueThatIsNotComparable()
    {
        var info = new ValueTypeInfo<TestClass>();
        Assert.False(info.IsKeyType);
        Assert.IsType<ValueSerializer<TestClass>>(info.CreateSerializer(_config.SerializerConfig));

        Exception error = Assert.Throws<InvalidOperationException>(() => info.CreateComparator(true, _config));
        Assert.Contains(typeof(TestClass).ToString(), error.Message);
    }

    /// <summary>The serializer of IntValue would create an IntValue instead of the subclass, which
    /// is what happens in Java.</summary>
    [Fact]
    public void TestSubclassOfBasicValue()
    {
        var info = new ValueTypeInfo<NamedIntValue>();
        Assert.False(info.IsBasicValueType);
        Assert.True(info.IsKeyType);
        TypeSerializer<NamedIntValue> serializer = info.CreateSerializer(_config.SerializerConfig);
        Assert.IsType<ValueSerializer<NamedIntValue>>(serializer);
        Assert.IsType<ValueComparator<NamedIntValue>>(info.CreateComparator(true, _config));

        var one = new NamedIntValue { Name = "one" };
        one.SetValue(1);
        var two = new NamedIntValue { Name = "two" };
        two.SetValue(2);
        CheckOrder(info, one, two);

        NamedIntValue copy = WriteAndRead(serializer, one);
        Assert.Equal(1, copy.GetValue());
        Assert.Equal("one", copy.Name);
    }

    // sorts with all ways to compare that a sorter or a join uses
    private void CheckOrder<T>(ValueTypeInfo<T> info, T smaller, T larger)
        where T : class, IValue, new()
    {
        TypeSerializer<T> serializer = info.CreateSerializer(_config.SerializerConfig);
        foreach (bool ascending in new[] { true, false })
        {
            TypeComparator<T> comparator = info.CreateComparator(ascending, _config);
            int expected = ascending ? -1 : 1;
            Assert.Equal(expected, Math.Sign(comparator.Compare(smaller, larger)));
            Assert.Equal(
                expected,
                Math.Sign(
                    comparator.CompareSerialized(
                        Serialized(serializer, smaller), Serialized(serializer, larger))));

            TypeComparator<T> other = comparator.Duplicate();
            Assert.Equal(comparator.GetType(), other.GetType());
            comparator.SetReference(smaller);
            other.SetReference(larger);
            Assert.True(comparator.EqualToReference(smaller));
            Assert.False(comparator.EqualToReference(larger));
            // compares the other reference with this one
            Assert.Equal(-expected, Math.Sign(comparator.CompareToReference(other)));
        }
    }

    private static T WriteAndRead<T>(TypeSerializer<T> serializer, T value) =>
        serializer.Deserialize(Serialized(serializer, value));

    private static DataInputDeserializer Serialized<T>(TypeSerializer<T> serializer, T value)
    {
        var output = new DataOutputSerializer(16);
        serializer.Serialize(value, output);
        return new DataInputDeserializer(output.GetCopyOfBuffer());
    }

    public class TestClass : IValue
    {
        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    public class AlternativeClass : IValue
    {
        public void Write(IDataOutputView output)
        {
        }

        public void Read(IDataInputView input)
        {
        }
    }

    private sealed class Amount : IValue, IComparable<Amount>
    {
        public long Cents { get; set; }

        public void Write(IDataOutputView output) => output.WriteLong(Cents);

        public void Read(IDataInputView input) => Cents = input.ReadLong();

        public int CompareTo(Amount? other) => Cents.CompareTo(other!.Cents);

        public override bool Equals(object? obj) => obj is Amount other && other.Cents == Cents;

        public override int GetHashCode() => Cents.GetHashCode();
    }

    private sealed class CopyableAmount : ICopyableValue<CopyableAmount>, IComparable<CopyableAmount>
    {
        public long Cents { get; set; }

        public int BinaryLength => 8;

        public void Write(IDataOutputView output) => output.WriteLong(Cents);

        public void Read(IDataInputView input) => Cents = input.ReadLong();

        public void CopyTo(CopyableAmount target) => target.Cents = Cents;

        public CopyableAmount Copy() => new() { Cents = Cents };

        public void Copy(IDataInputView source, IDataOutputView target) => target.WriteLong(source.ReadLong());

        public int CompareTo(CopyableAmount? other) => Cents.CompareTo(other!.Cents);

        public override bool Equals(object? obj) => obj is CopyableAmount other && other.Cents == Cents;

        public override int GetHashCode() => Cents.GetHashCode();
    }

    // implements IValue again, so that the name is written as well
    private sealed class NamedIntValue : IntValue, IValue
    {
        public string Name { get; set; } = "";

        public new void Write(IDataOutputView output)
        {
            base.Write(output);
            output.WriteUTF(Name);
        }

        public new void Read(IDataInputView input)
        {
            base.Read(input);
            Name = input.ReadUTF();
        }
    }
}
