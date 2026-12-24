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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Common.TypeUtils.Base.Arrays;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>
/// Tests for the <see cref="PojoRecordFactory{T}"/>.
///
/// <para>PORT NOTE: the counterpart of Java's <c>RecordBuilderFactoryTest</c>. There, a builder collects
/// the values. In the port, the factory reads them itself.</para>
/// </summary>
public class PojoRecordFactoryTest
{
    private static readonly FieldInfo[] Fields =
        Array.ConvertAll(["I1", "I2", "S1", "S2"], name => GetField<TestRecord>(name)!);

    [Fact]
    public void TestNoDefaultOrParamMapping() =>
        Assert.Equal(new TestRecord(50, 100, null, "test"), Create(Fields, 50, 100, null, "test"));

    /// <summary>Test restoring from fields [I2, S1].</summary>
    [Fact]
    public void TestNewFieldsAdded() =>
        Assert.Equal(new TestRecord(0, 100, "test", null), Create(Fields[1..3], 100, "test"));

    [Fact]
    public void TestFieldsAddedRemovedAndRearranged() =>
        Assert.Equal(
            new TestRecord(100, 0, null, "test"),
            Create([Fields[3], null, Fields[0]], "test", "removed", 100));

    [Fact]
    public void TestReorderFields() =>
        Assert.Equal(
            new TestRecord(1, 2, "3", "4"),
            Create([Fields[3], Fields[1], Fields[2], Fields[0]], "4", 2, "3", 1));

    [Fact]
    public void TestMissingRequiredField()
    {
        var exception = Assert.Throws<IOException>(() => Create(Fields, 50, null, "3", "4"));
        Assert.Equal(
            $"The serialized POJO contains null for the field 'I2' of {typeof(TestRecord)}, which has the"
                + " non-nullable type System.Int32. Use a nullable type instead.",
            exception.Message);
    }

    /// <summary>PORT NOTE: Java's records cannot declare default values.</summary>
    [Fact]
    public void TestDeclaredDefaultValues()
    {
        RecordWithDefaults record = Create<RecordWithDefaults>([GetField<RecordWithDefaults>("Id")], 1);
        Assert.Equal(new RecordWithDefaults(1), record);
        Assert.Equal((5, 7, "default", null, 1.5), (record.A, record.B, record.C, record.D, record.E));

        // null is a value, too
        record = Create<RecordWithDefaults>(
            [GetField<RecordWithDefaults>("B"), GetField<RecordWithDefaults>("C")], null, null);
        Assert.Equal((0, 5, null, null), (record.Id, record.A, record.B, record.C));
    }

    /// <summary>The serializer of a field can create another collection than the constructor
    /// needs.</summary>
    [Fact]
    public void TestSerializerWithOtherCollection()
    {
        TypeSerializer<IList<string>> serializer =
            new ConvertingSerializer<IList<string>, string[]>(StringArraySerializer.Instance!);
        PojoFieldSerializer<RecordWithList>[] serializers =
            [serializer.CreatePojoField<RecordWithList>(GetField<RecordWithList>("List"))];
        var factory = new PojoRecordFactory<RecordWithList>(
            PojoFieldUtils.GetConstructor(typeof(RecordWithList))!, serializers);

        var input = new DataInputDeserializer([0, 0, 0, 0, 2, 2, (byte)'a', 2, (byte)'b']);
        Assert.Equal(["a", "b"], factory.Deserialize(serializers, input, null).List!);
        Assert.Null(factory.Deserialize(serializers, new DataInputDeserializer([1]), null).List);
    }

    private static TestRecord Create(FieldInfo?[] fields, params object?[] values) =>
        Create<TestRecord>(fields, values);

    private static T Create<T>(FieldInfo?[] fields, params object?[] values)
        where T : class
    {
        var output = new DataOutputSerializer(64);
        var serializers = new PojoFieldSerializer<T>[fields.Length];
        for (int i = 0; i < fields.Length; i++)
        {
            Type type = fields[i]?.FieldType ?? values[i]!.GetType();
            TypeSerializer serializer =
                type == typeof(string) ? StringSerializer.Instance : IntSerializer.Instance;
            serializers[i] = serializer.CreatePojoField<T>(fields[i]);

            output.WriteBoolean(values[i] is null);
            if (values[i] is string text)
            {
                StringSerializer.Instance.Serialize(text, output);
            }
            else if (values[i] is int number)
            {
                IntSerializer.Instance.Serialize(number, output);
            }
        }

        var factory = new PojoRecordFactory<T>(PojoFieldUtils.GetConstructor(typeof(T))!, serializers);
        var input = new DataInputDeserializer(output.GetCopyOfBuffer());
        T record = factory.Deserialize(serializers, input, null);
        Assert.Equal(0, input.Available);
        return record;
    }

    private static FieldInfo? GetField<T>(string name) => TypeExtractor.GetDeclaredField(typeof(T), name);

    public record TestRecord(int I1, int I2, string? S1, string? S2);

    public record RecordWithList(List<string>? List);

    public record RecordWithDefaults(
        int Id, int A = 5, int? B = 7, string? C = "default", string? D = null, double E = 1.5);
}
