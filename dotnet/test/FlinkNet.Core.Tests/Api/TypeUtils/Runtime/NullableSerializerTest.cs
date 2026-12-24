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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Unit tests for <see cref="NullableSerializer{T}"/>.</summary>
public abstract class NullableSerializerTestBase(bool isPaddingNullValue) : SerializerTestBase<int?>
{
    protected override TypeSerializer<int?> CreateSerializer() =>
        NullableSerializer.WrapIfNullIsNotSupported(
            new ConvertingSerializer<int?, int>(IntSerializer.Instance), isPaddingNullValue);

    protected override int ExpectedLength => isPaddingNullValue ? 5 : -1;

    protected override int?[] GetTestData() => [5, -1, null, 5];

    [Fact]
    public void TestWrappingNotNeeded() =>
        Assert.Same(
            StringSerializer.Instance,
            NullableSerializer.WrapIfNullIsNotSupported(StringSerializer.Instance, isPaddingNullValue));

    [Fact]
    public void TestWrappingNeeded()
    {
        TypeSerializer<int?> serializer = CreateSerializer();

        Assert.IsType<NullableSerializer<int?>>(serializer);
        Assert.Same(
            serializer, NullableSerializer.WrapIfNullIsNotSupported(serializer, isPaddingNullValue));
        Assert.Same(serializer, NullableSerializer.Wrap(serializer, isPaddingNullValue));
    }

    [Fact]
    public void TestFormat()
    {
        Assert.Equal("0000000005", Convert.ToHexString(Write(CreateSerializer(), 5)));
        Assert.Equal(
            isPaddingNullValue ? "0100000000" : "01", Convert.ToHexString(Write(CreateSerializer(), null)));
    }

    /// <summary>The flag of a type without null is always the same, but it is a part of Java's
    /// format.</summary>
    [Fact]
    public void TestNonNullableValueType()
    {
        TypeSerializer<int> serializer =
            NullableSerializer.WrapIfNullIsNotSupported(IntSerializer.Instance, isPaddingNullValue);

        Assert.Equal("0000000005", Convert.ToHexString(Write(serializer, 5)));
        Assert.Equal(5, Read(serializer, [0, 0, 0, 0, 5]));

        byte[] nullValue = Write(CreateSerializer(), null);
        var exception = Assert.Throws<IOException>(() => Read(serializer, nullValue));
        Assert.Contains("the non-nullable value type System.Int32", exception.Message);
        Assert.Throws<IOException>(
            () => serializer.Deserialize(1, new DataInputDeserializer(nullValue)));
    }

    [Fact]
    public void TestReuse()
    {
        TypeSerializer<IntValue> serializer =
            NullableSerializer.Wrap(IntValueSerializer.Instance, isPaddingNullValue);
        var reuse = new IntValue();

        Assert.Same(reuse, serializer.Copy(new IntValue(5), reuse));
        Assert.Equal(5, reuse.GetValue());
        Assert.Same(reuse, serializer.Deserialize(reuse, Input(new IntValue(6))));
        Assert.Equal(6, reuse.GetValue());

        Assert.Null(serializer.Copy(null!, reuse));
        Assert.Null(serializer.Deserialize(reuse, Input(null!)));
        Assert.Equal(7, serializer.Copy(new IntValue(7), null!).GetValue());
        Assert.Equal(8, serializer.Deserialize(null!, Input(new IntValue(8))).GetValue());

        IDataInputView Input(IntValue value) => new DataInputDeserializer(Write(serializer, value));
    }

    [Fact]
    public void TestProperties()
    {
        TypeSerializer<IntValue> mutable =
            NullableSerializer.Wrap(IntValueSerializer.Instance, isPaddingNullValue);
        TypeSerializer<IntValue> other = NullableSerializer.Wrap(
            new RecordingSerializer<IntValue>((value, number) => value.SetValue(number)),
            isPaddingNullValue);

        Assert.False(mutable.IsImmutableType);
        Assert.True(CreateSerializer().IsImmutableType);
        Assert.Same(mutable, mutable.Duplicate());
        Assert.Equal(CreateSerializer(), CreateSerializer());
        Assert.Equal(CreateSerializer().GetHashCode(), CreateSerializer().GetHashCode());
        Assert.False(mutable.Equals(other));
        Assert.False(mutable.Equals(IntValueSerializer.Instance));
    }

    [Fact]
    public void TestDuplicateOfStatefulSerializer()
    {
        TypeSerializer<IntValue> serializer = NullableSerializer.Wrap(
            new RecordingSerializer<IntValue>((value, number) => value.SetValue(number)),
            isPaddingNullValue);

        TypeSerializer<IntValue> duplicate = serializer.Duplicate();

        Assert.NotSame(serializer, duplicate);
        Assert.Equal(serializer, duplicate);
        Assert.Equal(serializer.Length, duplicate.Length);
        Assert.Equal(ExpectedLength, duplicate.Length);
    }
}

public class NullableSerializerWithPaddingTest() : NullableSerializerTestBase(isPaddingNullValue: true)
{
    /// <summary>A serializer without a fixed length cannot be padded.</summary>
    [Fact]
    public void TestVariableLength()
    {
        TypeSerializer<string> serializer = NullableSerializer.Wrap(StringSerializer.Instance, true);

        Assert.Equal(-1, serializer.Length);
        Assert.Equal("01", Convert.ToHexString(Write(serializer, null!)));
    }

    /// <summary>Data without padding has another format.</summary>
    [Fact]
    public void TestCompatibilityOfPadding()
    {
        TypeSerializer<int> padded = NullableSerializer.Wrap(IntSerializer.Instance, true);
        TypeSerializer<int> notPadded = NullableSerializer.Wrap(IntSerializer.Instance, false);

        Assert.True(IsCompatible(padded, padded));
        Assert.True(IsCompatible(notPadded, notPadded));
        Assert.False(IsCompatible(padded, notPadded));
        Assert.False(IsCompatible(notPadded, padded));
        Assert.Equal(5, WriteAndReadSnapshot(padded).RestoreSerializer().Length);
        Assert.Equal(-1, WriteAndReadSnapshot(notPadded).RestoreSerializer().Length);

        static bool IsCompatible(TypeSerializer<int> serializer, TypeSerializer<int> oldSerializer) =>
            serializer.SnapshotConfiguration()
                .ResolveSchemaCompatibility(WriteAndReadSnapshot(oldSerializer))
                .IsCompatibleAsIs();
    }
}

public class NullableSerializerWithoutPaddingTest() : NullableSerializerTestBase(isPaddingNullValue: false)
{
    [Fact]
    public void TestCheckIfNullSupported()
    {
        Assert.True(NullableSerializer.CheckIfNullSupported(StringSerializer.Instance));
        Assert.True(NullableSerializer.CheckIfNullSupported(CreateSerializer()));
        Assert.False(NullableSerializer.CheckIfNullSupported(IntSerializer.Instance));
        Assert.False(NullableSerializer.CheckIfNullSupported(IntValueSerializer.Instance));
        Assert.False(NullableSerializer.CheckIfNullSupported(
            new ConvertingSerializer<int?, int>(IntSerializer.Instance)));
        Assert.Throws<ArgumentNullException>(() => NullableSerializer.CheckIfNullSupported<int>(null!));
        Assert.Throws<ArgumentNullException>(() => NullableSerializer.Wrap<int>(null!, false));
    }

    /// <summary>A serializer that writes null must also be able to read and copy it.</summary>
    [Fact]
    public void TestSerializerWithIncompleteNullSupport()
    {
        AssertError(
            new FaultySerializer { FixedLength = 2 },
            "The serialized form of the null value should have the same length as any other");
        AssertError(new FaultySerializer { ReadsNull = false }, "does not deserialize");
        AssertError(new FaultySerializer { CopiesNull = false }, "has to be able properly copy null value");
        Assert.True(NullableSerializer.CheckIfNullSupported(new FaultySerializer()));

        static void AssertError(TypeSerializer<string> serializer, string expectedMessage)
        {
            var exception = Assert.Throws<ArgumentException>(
                () => NullableSerializer.CheckIfNullSupported(serializer));
            Assert.Contains(expectedMessage, exception.Message);
        }
    }

    /// <summary>A conversion does not hide that null is already supported.</summary>
    [Fact]
    public void TestConvertedSerializerIsNotWrappedTwice()
    {
        TypeSerializer<List<int>> serializer =
            new ConvertingSerializer<List<int>, IList<int>>(
                new NullableListTypeInfo<int>().CreateSerializer(new SerializerConfigImpl()));

        Assert.Same(serializer, NullableSerializer.Wrap(serializer, false));
        Assert.True(NullableSerializer.CheckIfNullSupported(serializer));
    }

    /// <summary>Writes one byte, and only supports null as far as its properties say.</summary>
    private sealed class FaultySerializer : TypeSerializerSingleton<string>
    {
        public int FixedLength { get; init; } = 1;

        public bool ReadsNull { get; init; } = true;

        public bool CopiesNull { get; init; } = true;

        public override bool IsImmutableType => true;

        public override int Length => FixedLength;

        public override string CreateInstance() => "";

        public override string Copy(string from) => CopiesNull ? from : from ?? "";

        public override string Copy(string from, string reuse) => Copy(from);

        public override void Serialize(string record, IDataOutputView target) => target.WriteByte(0);

        public override string Deserialize(IDataInputView source) => ReadsNull ? null! : "";

        public override string Deserialize(string reuse, IDataInputView source) => Deserialize(source);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            target.WriteByte(source.ReadByte());

        public override TypeSerializerSnapshot<string> SnapshotConfiguration() =>
            throw new NotSupportedException();
    }
}
