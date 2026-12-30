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
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Runtime.State;
using FlinkNet.Runtime.State.Ttl;
using FlinkNet.Tests.Runtime.State.Ttl;
using FlinkNet.Tests.TestUtils.StateMigration;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Runtime.State;

/// <summary>
/// Tests for <see cref="RestoredStateConverter"/>.
///
/// <para>PORT NOTE: replaces Java's <c>TtlAwareSerializerTest</c> and
/// <c>TtlAwareSerializerSnapshotWrapperTest</c>, which test how Java decides whether to add or remove the
/// timestamps of state that expires.</para>
/// </summary>
public class RestoredStateConverterTest
{
    private readonly MockTtlTimeProvider _time = new() { Time = 42 };

    [Fact]
    public void TestAddTimestamps()
    {
        Assert.Equal(new TtlValue<int>(5, 42), Convert(
            IntSerializer.Instance, WithTimestamp(IntSerializer.Instance), 5));
        Assert.Equal(
            [new TtlValue<int>(5, 42), new TtlValue<int>(6, 42)],
            Convert(
                new ListSerializer<int>(IntSerializer.Instance),
                new ListSerializer<TtlValue<int>>(WithTimestamp(IntSerializer.Instance)),
                [5, 6]));
        Assert.Equal(
            new Dictionary<int, TtlValue<string>> { [1] = new("a", 42), [2] = new("b", 42) },
            Convert(
                new MapSerializer<int, string>(IntSerializer.Instance, StringSerializer.Instance),
                new MapSerializer<int, TtlValue<string>>(
                    IntSerializer.Instance, WithTimestamp(StringSerializer.Instance)),
                new Dictionary<int, string> { [1] = "a", [2] = "b" }));
    }

    [Fact]
    public void TestRemoveTimestamps()
    {
        Assert.Equal(5, Convert(
            WithTimestamp(IntSerializer.Instance), IntSerializer.Instance, new TtlValue<int>(5, 1)));
        Assert.Equal(
            [5, 6],
            Convert(
                new ListSerializer<TtlValue<int>>(WithTimestamp(IntSerializer.Instance)),
                new ListSerializer<int>(IntSerializer.Instance),
                [new TtlValue<int>(5, 1), new TtlValue<int>(6, 2)]));
        Assert.Equal(
            new Dictionary<int, string> { [1] = "a" },
            Convert(
                new MapSerializer<int, TtlValue<string>>(
                    IntSerializer.Instance, WithTimestamp(StringSerializer.Instance)),
                new MapSerializer<int, string>(IntSerializer.Instance, StringSerializer.Instance),
                new Dictionary<int, TtlValue<string>> { [1] = new("a", 7) }));
    }

    /// <summary>Another type can be serialized in the same way, for example <c>int?</c> and
    /// <c>int</c>.</summary>
    [Fact]
    public void TestChangeType()
    {
        TypeSerializer<int?> nullable = CreateNullableSerializer();
        Assert.Equal<int?>(5, Convert(IntSerializer.Instance, nullable, 5));
        Assert.Equal(5, Convert(nullable, IntSerializer.Instance, 5));

        // together with the timestamp
        Assert.Equal(
            new TtlValue<int?>(5, 1),
            Convert(WithTimestamp(IntSerializer.Instance), WithTimestamp(nullable), new TtlValue<int>(5, 1)));
        Assert.Equal(new TtlValue<int?>(5, 42), Convert(IntSerializer.Instance, WithTimestamp(nullable), 5));
        Assert.Equal<int?>(
            5, Convert(WithTimestamp(IntSerializer.Instance), nullable, new TtlValue<int>(5, 1)));

        // in a list or map
        Assert.Equal(
            [5, 6],
            Convert(
                new ListSerializer<int>(IntSerializer.Instance), new ListSerializer<int?>(nullable), [5, 6]));
        Assert.Equal(
            new Dictionary<string, int?> { ["a"] = 5 },
            Convert(
                new MapSerializer<string, int>(StringSerializer.Instance, IntSerializer.Instance),
                new MapSerializer<string, int?>(StringSerializer.Instance, nullable),
                new Dictionary<string, int> { ["a"] = 5 }));
    }

    /// <summary>The previous state can contain null, but the new type does not support this.</summary>
    [Fact]
    public void TestNullOfOtherType() =>
        Assert.Throws<StateMigrationException>(
            () => Convert(CreateNullableSerializer(), IntSerializer.Instance, null));

    [Fact]
    public void TestIncompatibleTypes()
    {
        Assert.Null(CreateConverter(IntSerializer.Instance, StringSerializer.Instance));
        Assert.Null(CreateConverter(IntSerializer.Instance, new ListSerializer<int>(IntSerializer.Instance)));
        Assert.Null(CreateConverter(IntSerializer.Instance, WithTimestamp(StringSerializer.Instance)));
        Assert.Null(CreateConverter(WithTimestamp(IntSerializer.Instance), StringSerializer.Instance));
        Assert.Null(
            CreateConverter(
                new ListSerializer<int>(IntSerializer.Instance),
                new ListSerializer<TtlValue<string>>(WithTimestamp(StringSerializer.Instance))));
        Assert.Null(
            CreateConverter(
                new MapSerializer<int, string>(IntSerializer.Instance, StringSerializer.Instance),
                new MapSerializer<long, TtlValue<string>>(
                    LongSerializer.Instance, WithTimestamp(StringSerializer.Instance))));

        // the type is the same, but the serializer says that it cannot read the state
        Assert.Null(
            CreateConverter(
                new TestType.V1TestTypeSerializer(), WithTimestamp(
                    new TestType.IncompatibleTestTypeSerializer())));
        Assert.NotNull(
            CreateConverter(
                new TestType.V1TestTypeSerializer(), WithTimestamp(new TestType.V2TestTypeSerializer())));
    }

    private static TtlSerializer<T> WithTimestamp<T>(TypeSerializer<T> serializer) =>
        new(LongSerializer.Instance, serializer);

    private static TypeSerializer<int?> CreateNullableSerializer()
    {
        var descriptor = new ValueStateDescriptor<int?>("state");
        descriptor.InitializeSerializerUnlessSet(new ExecutionConfig());
        return descriptor.GetSerializer();
    }

    private TTo Convert<TFrom, TTo>(TypeSerializer<TFrom> from, TypeSerializer<TTo> to, TFrom value) =>
        CreateConverter(from, to)!(value);

    private Func<TFrom, TTo>? CreateConverter<TFrom, TTo>(TypeSerializer<TFrom> from, TypeSerializer<TTo> to)
    {
        // as in a checkpoint
        var output = new DataOutputSerializer(64);
        TypeSerializerSnapshot.WriteVersionedSnapshot(output, from.SnapshotConfiguration());
        TypeSerializerSnapshot restored = TypeSerializerSnapshot.ReadVersionedSnapshot(
            new DataInputDeserializer(output.GetCopyOfBuffer()));
        return RestoredStateConverter.Create<TFrom, TTo>(to.SnapshotConfiguration(), restored, _time);
    }
}
