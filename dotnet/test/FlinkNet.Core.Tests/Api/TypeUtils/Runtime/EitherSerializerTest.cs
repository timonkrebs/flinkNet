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
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Tests the serializer that <see cref="EitherTypeInfo{TLeft, TRight}"/> creates.</summary>
public abstract class EitherSerializerTestBase<TLeft, TRight> : SerializerTestBase<Either<TLeft, TRight>>
{
    protected abstract EitherTypeInfo<TLeft, TRight> TypeInfo { get; }

    protected override TypeSerializer<Either<TLeft, TRight>> CreateSerializer() =>
        TypeInfo.CreateSerializer(new SerializerConfigImpl());

    protected override int ExpectedLength => -1;

    protected static Either<TLeft, TRight> Left(TLeft value) => Either.Left<TLeft, TRight>(value);

    protected static Either<TLeft, TRight> Right(TRight value) => Either.Right<TLeft, TRight>(value);
}

/// <summary>Tests an Either of a string and a double.</summary>
public class StringDoubleEitherSerializerTest : EitherSerializerTestBase<string, double>
{
    protected override EitherTypeInfo<string, double> TypeInfo { get; } =
        new(BasicTypeInfo.StringTypeInfo, BasicTypeInfo.DoubleTypeInfo);

    protected override Either<string, double>[] GetTestData() =>
        [Left("banana"), Left(""), Right(32.0), Right(double.Epsilon), Right(double.MaxValue)];
}

/// <summary>Tests an Either of values.</summary>
public class StringValueDoubleValueEitherSerializerTest : EitherSerializerTestBase<StringValue, DoubleValue>
{
    protected override EitherTypeInfo<StringValue, DoubleValue> TypeInfo { get; } =
        new(ValueTypeInfo.StringValueTypeInfo, ValueTypeInfo.DoubleValueTypeInfo);

    protected override Either<StringValue, DoubleValue>[] GetTestData() =>
    [
        Left(new StringValue("banana")),
        Left(new StringValue("apple")),
        new Either<StringValue, DoubleValue>.Left(new StringValue("")),
        Right(new DoubleValue(32.0)),
        Right(new DoubleValue(double.Epsilon)),
        new Either<StringValue, DoubleValue>.Right(new DoubleValue(double.MaxValue)),
    ];
}

/// <summary>Tests an Either with a tuple.</summary>
public class EitherWithTupleSerializerTest : EitherSerializerTestBase<Tuple2<long, long>, double>
{
    protected override EitherTypeInfo<Tuple2<long, long>, double> TypeInfo { get; } =
        new(
            new TupleTypeInfo<Tuple2<long, long>>(BasicTypeInfo.LongTypeInfo, BasicTypeInfo.LongTypeInfo),
            BasicTypeInfo.DoubleTypeInfo);

    protected override Either<Tuple2<long, long>, double>[] GetTestData() =>
    [
        Left(new(2L, 9L)),
        Left(new(long.MinValue, long.MaxValue)),
        Right(32.0),
        Right(double.Epsilon),
        Right(double.MaxValue),
    ];
}

/// <summary>Tests an Either with a tuple of values.</summary>
public class EitherWithTupleValuesSerializerTest
    : EitherSerializerTestBase<Tuple2<LongValue, LongValue>, DoubleValue>
{
    protected override EitherTypeInfo<Tuple2<LongValue, LongValue>, DoubleValue> TypeInfo { get; } =
        new(
            new TupleTypeInfo<Tuple2<LongValue, LongValue>>(
                ValueTypeInfo.LongValueTypeInfo, ValueTypeInfo.LongValueTypeInfo),
            ValueTypeInfo.DoubleValueTypeInfo);

    protected override Either<Tuple2<LongValue, LongValue>, DoubleValue>[] GetTestData() =>
    [
        Left(new(new LongValue(2L), new LongValue(9L))),
        Left(new(new LongValue(long.MinValue), new LongValue(long.MaxValue))),
        Right(new DoubleValue(32.0)),
        Right(new DoubleValue(double.Epsilon)),
        Right(new DoubleValue(double.MaxValue)),
    ];
}

/// <summary>Tests an Either with a record. Its type information cannot create an instance of it. Java has
/// no counterpart.</summary>
public class EitherWithRecordSerializerTest
    : EitherSerializerTestBase<string, EitherWithRecordSerializerTest.Order>
{
    protected override EitherTypeInfo<string, Order> TypeInfo { get; } =
        (EitherTypeInfo<string, Order>)TypeInformation.Of<Either<string, Order>>();

    protected override bool AllowNullInstances => true;

    protected override Either<string, Order>[] GetTestData() =>
        [Left("a"), Right(new(1, "x")), Left("b"), Left("c"), Right(new(2, null)), Right(new(3, "y"))];

    public record Order(int Id, string? Name);
}

/// <summary>Tests for the <see cref="EitherSerializer{TLeft, TRight}"/>.</summary>
public class EitherSerializerTest
{
    private static readonly EitherSerializer<LongValue, DoubleValue> ValueSerializer =
        new(LongValueSerializer.Instance, DoubleValueSerializer.Instance);

    [Fact]
    public void TestEitherWithObjectReuse()
    {
        Either<LongValue, DoubleValue> left = Either.Left<LongValue, DoubleValue>(new LongValue());
        Either<LongValue, DoubleValue> right = Either.Right<LongValue, DoubleValue>(new DoubleValue());

        // the first copy creates a new instance of Left
        Either<LongValue, DoubleValue> copy0 = ValueSerializer.Copy(left, right);

        // then the cross-references are used for future copies
        Either<LongValue, DoubleValue> copy1 = ValueSerializer.Copy(right, copy0);
        Either<LongValue, DoubleValue> copy2 = ValueSerializer.Copy(left, copy1);

        // validate reference equality
        Assert.Same(right, copy1);
        Assert.Same(copy0, copy2);
        Assert.NotSame(left, copy0);

        // validate reference equality of contained objects
        Assert.Same(right.GetRight(), copy1.GetRight());
        Assert.Same(copy0.GetLeft(), copy2.GetLeft());
    }

    [Fact]
    public void TestSerializeIndividually()
    {
        Either<LongValue, DoubleValue> left = Either.Left<LongValue, DoubleValue>(new LongValue());
        Either<LongValue, DoubleValue> right = Either.Right<LongValue, DoubleValue>(new DoubleValue());

        var output = new DataOutputSerializer(64);
        ValueSerializer.Serialize(left, output);
        ValueSerializer.Serialize(right, output);
        ValueSerializer.Serialize(left, output);
        var input = new DataInputDeserializer(output.GetCopyOfBuffer());

        // the first deserialization creates a new instance of Left
        Either<LongValue, DoubleValue> copy0 = ValueSerializer.Deserialize(right, input);

        // then the cross-references are used for future copies
        Either<LongValue, DoubleValue> copy1 = ValueSerializer.Deserialize(copy0, input);
        Either<LongValue, DoubleValue> copy2 = ValueSerializer.Deserialize(copy1, input);

        // validate reference equality
        Assert.Same(right, copy1);
        Assert.Same(copy0, copy2);

        // validate reference equality of contained objects
        Assert.Same(right.GetRight(), copy1.GetRight());
        Assert.Same(copy0.GetLeft(), copy2.GetLeft());
    }

    // --- not in the Java test ---

    [Fact]
    public void TestReuseChangesValues()
    {
        Either<LongValue, DoubleValue> reuse = Either.Left<LongValue, DoubleValue>(new LongValue(1));
        LongValue reusedLeft = reuse.GetLeft();

        Either<LongValue, DoubleValue> right = ValueSerializer.Copy(
            Either.Right<LongValue, DoubleValue>(new DoubleValue(2)), reuse);
        DoubleValue reusedRight = right.GetRight();
        Assert.Equal("Right(2.0)", right.ToString());
        Assert.Equal("Left(1)", reuse.ToString());

        Either<LongValue, DoubleValue> left =
            Read(ValueSerializer, Write(ValueSerializer, Either.Left<LongValue, DoubleValue>(new(3))), right);
        Assert.Same(reuse, left);
        Assert.Same(reusedLeft, left.GetLeft());
        Assert.Equal(3, reusedLeft.GetValue());

        Assert.Same(right, ValueSerializer.Copy(Either.Right<LongValue, DoubleValue>(new(4)), left));
        Assert.Same(reusedRight, right.GetRight());
        Assert.Equal(4, reusedRight.GetValue());
        Assert.Equal(3, reusedLeft.GetValue());

        Assert.Same(left, ValueSerializer.Copy(Either.Left<LongValue, DoubleValue>(new(5)), right));
        Assert.Same(reusedLeft, left.GetLeft());
        Assert.Equal(5, reusedLeft.GetValue());

        byte[] serialized = Write(ValueSerializer, Either.Right<LongValue, DoubleValue>(new(6)));
        Assert.Same(right, Read(ValueSerializer, serialized, left));
        Assert.Same(reusedRight, right.GetRight());
        Assert.Equal(6, reusedRight.GetValue());
    }

    [Fact]
    public void TestCopyIsDeep()
    {
        Either<LongValue, DoubleValue> left = Either.Left<LongValue, DoubleValue>(new LongValue(1));
        Either<LongValue, DoubleValue> right = Either.Right<LongValue, DoubleValue>(new DoubleValue(2));

        Assert.NotSame(left.GetLeft(), ValueSerializer.Copy(left).GetLeft());
        Assert.NotSame(right.GetRight(), ValueSerializer.Copy(right).GetRight());
    }

    [Fact]
    public void TestInvalidArguments()
    {
        Assert.Throws<ArgumentNullException>(
            () => new EitherSerializer<string, int>(null!, IntSerializer.Instance));
        Assert.Throws<ArgumentNullException>(
            () => new EitherSerializer<int, string>(IntSerializer.Instance, null!));

        Assert.Throws<ArgumentNullException>(() => Write(ValueSerializer, null!));
        Assert.Throws<ArgumentNullException>(() => ValueSerializer.Copy(null!));
        Assert.Throws<ArgumentNullException>(
            () => ValueSerializer.Copy(null!, ValueSerializer.CreateInstance()));
    }

    [Fact]
    public void TestSerializedFormat()
    {
        // these bytes are those of Java
        var serializer = new EitherSerializer<string, int>(StringSerializer.Instance, IntSerializer.Instance);
        Assert.Equal([1, 2, (byte)'a'], Write(serializer, Either.Left<string, int>("a")));
        Assert.Equal([0, 0, 0, 0, 5], Write(serializer, Either.Right<string, int>(5)));

        // any other byte also stands for a Left
        Assert.Equal(Either.Left<string, int>("a"), Read(serializer, [42, 2, (byte)'a']));
        Assert.Equal([1, 2, (byte)'a'], Copy(serializer, [42, 2, (byte)'a']));
    }

    [Fact]
    public void TestCreateInstance()
    {
        Assert.Equal(
            Either.Right<LongValue, DoubleValue>(new DoubleValue()), ValueSerializer.CreateInstance());

        // in Java, a type without instances is a NullPointerException, which also breaks the reuse
        var ofUri = new EitherSerializer<int, Uri>(IntSerializer.Instance, new WithoutInstance());
        Assert.Null(ofUri.CreateInstance());
        Assert.Equal(Either.Left<int, Uri>(1), ofUri.Copy(Either.Left<int, Uri>(1), ofUri.CreateInstance()));
        Assert.Equal(Either.Left<int, Uri>(1), Read(ofUri, [1, 0, 0, 0, 1], ofUri.CreateInstance()));
    }

    [Fact]
    public void TestDuplicateOfStatefulSerializers()
    {
        Assert.Same(ValueSerializer, ValueSerializer.Duplicate());

        var recording = new RecordingSerializer<LongValue>((value, number) => value.SetValue(number));
        var left = new EitherSerializer<LongValue, DoubleValue>(recording, DoubleValueSerializer.Instance);
        var duplicate = (EitherSerializer<LongValue, DoubleValue>)left.Duplicate();
        Assert.NotSame(left, duplicate);
        Assert.NotSame(recording, duplicate.LeftSerializer);
        Assert.Same(left.RightSerializer, duplicate.RightSerializer);
        Assert.Equal(left, duplicate);

        var right = new EitherSerializer<DoubleValue, LongValue>(DoubleValueSerializer.Instance, recording);
        Assert.NotSame(
            recording, ((EitherSerializer<DoubleValue, LongValue>)right.Duplicate()).RightSerializer);
    }

    [Fact]
    public void TestEqualsAndHashCode()
    {
        var same = new EitherSerializer<LongValue, DoubleValue>(
            LongValueSerializer.Instance, DoubleValueSerializer.Instance);
        Assert.Equal(ValueSerializer, same);
        Assert.Equal(ValueSerializer.GetHashCode(), same.GetHashCode());

        var otherLeft = new EitherSerializer<LongValue, DoubleValue>(
            new CopyableValueSerializer<LongValue>(), DoubleValueSerializer.Instance);
        var otherRight = new EitherSerializer<LongValue, DoubleValue>(
            LongValueSerializer.Instance, new CopyableValueSerializer<DoubleValue>());
        Assert.NotEqual(ValueSerializer, otherLeft);
        Assert.NotEqual(ValueSerializer, otherRight);
        Assert.False(ValueSerializer.Equals(LongValueSerializer.Instance));
    }

    /// <summary>A serializer of an immutable type that has no empty instance.</summary>
    private sealed class WithoutInstance : TypeSerializerSingleton<Uri>
    {
        public override bool IsImmutableType => true;

        public override Uri CreateInstance() => null!;

        public override Uri Copy(Uri from) => from;

        public override Uri Copy(Uri from, Uri reuse) => from;

        public override int Length => -1;

        public override void Serialize(Uri record, IDataOutputView target) =>
            target.WriteUTF(record.ToString());

        public override Uri Deserialize(IDataInputView source) => new(source.ReadUTF());

        public override Uri Deserialize(Uri reuse, IDataInputView source) => Deserialize(source);

        public override void Copy(IDataInputView source, IDataOutputView target) =>
            target.WriteUTF(source.ReadUTF());

        public override TypeSerializerSnapshot<Uri> SnapshotConfiguration() =>
            throw new NotSupportedException();
    }
}
