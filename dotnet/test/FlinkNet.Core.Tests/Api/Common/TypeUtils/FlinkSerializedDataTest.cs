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

using System.Buffers.Binary;
using System.Globalization;
using System.Numerics;
using System.Text;
using System.Text.RegularExpressions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.Tuples;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using FlinkNet.Types;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>
/// Reads the files that Flink 1.7 to 2.2 have written for Java's upgrade tests
/// (<c>flink-core/src/test/resources</c>). For every specification of these tests and every version, there
/// is a serialized object and the snapshot of its serializer.
///
/// <para>The port must write the same bytes. Only the names of the classes are different, so the test
/// replaces those in the files. Then the port has to restore the serializer from Flink's snapshot, and to
/// read Flink's object with it.</para>
/// </summary>
public class FlinkSerializedDataTest
{
    private static readonly ILookup<string, string> DirectoriesBySpecification =
        Directory.GetDirectories(FindTestResources())
            .Select(path => (path, match: Regex.Match(Path.GetFileName(path), @"^(.+)-\d+\.\d+$")))
            .Where(directory => directory.match.Success)
            .ToLookup(directory => directory.match.Groups[1].Value, directory => directory.path);

    /// <summary>These serializers are not ported yet, except for those of decimals and rows, which have tests
    /// of their own.</summary>
    private static readonly string[] OtherSpecifications =
    [
        "big-dec-serializer",
        "date-serializer",
        "kryo-custom-type-serializer-changed-registration-order",
        "kryo-type-serializer-changed-registration-order",
        "kryo-type-serializer-empty-config",
        "kryo-type-serializer-unrelated-config-after-restore",
        "row-serializer",
        "sql-date-serializer",
        "sql-time-serializer",
        "sql-timestamp-serializer",
        "variant-serializer",
    ];

    private static readonly Dictionary<string, ISpecification> Specifications = new()
    {
        // BasicTypeSerializerUpgradeTest
        ["big-int-serializer"] = Specify(
            BigIntSerializer.Instance,
            BigInteger.Parse("123456789012345678901234567890123456", CultureInfo.InvariantCulture)),
        ["boolean-serializer"] = Specify(BooleanSerializer.Instance, true),
        ["boolean-value-serializer"] = Specify(BooleanValueSerializer.Instance, new BooleanValue(true)),
        ["byte-serializer"] = Specify(ByteSerializer.Instance, (sbyte)42),
        ["byte-value-serializer"] = Specify(ByteValueSerializer.Instance, new ByteValue(42)),
        ["char-serializer"] = Specify(CharSerializer.Instance, char.MaxValue),
        ["char-value-serializer"] = Specify(CharValueSerializer.Instance, new CharValue((char)42)),
        ["double-serializer"] = Specify(DoubleSerializer.Instance, 12345.6789),
        ["double-value-serializer"] = Specify(DoubleValueSerializer.Instance, new DoubleValue(12345.6789)),
        ["float-serializer"] = Specify(FloatSerializer.Instance, 123.456f),
        ["float-value-serializer"] = Specify(FloatValueSerializer.Instance, new FloatValue(123.456f)),
        ["int-serializer"] = Specify(IntSerializer.Instance, 123456),
        ["int-value-serializer"] = Specify(IntValueSerializer.Instance, new IntValue(123456)),
        ["long-serializer"] = Specify(LongSerializer.Instance, 1234567890L),
        ["long-value-serializer"] = Specify(LongValueSerializer.Instance, new LongValue(1234567890)),
        ["null-value-serializer"] = Specify(NullValueSerializer.Instance, NullValue.GetInstance()),
        ["short-serializer"] = Specify(ShortSerializer.Instance, (short)123),
        ["short-value-serializer"] = Specify(ShortValueSerializer.Instance, new ShortValue(123)),
        ["string-serializer"] = Specify(StringSerializer.Instance, "123456789012345678901234567890123456"),
        ["string-value-serializer"] = Specify(
            StringValueSerializer.Instance, new StringValue("123456789012345678901234567890123456")),

        // PrimitiveArraySerializerUpgradeTest
        ["boolean-primitive-array-serializer"] = SpecifyDetectedType(new[] { true, false }),
        ["byte-primitive-array-serializer"] = SpecifyDetectedType(CreateArray(i => (byte)i)),
        ["char-primitive-array-serializer"] = SpecifyDetectedType(CreateArray(i => (char)i)),
        ["double-primitive-array-serializer"] = SpecifyDetectedType(CreateArray(i => (double)(i + 0.1f))),
        ["float-primitive-array-serializer"] = SpecifyDetectedType(CreateArray(i => i + 0.2f)),
        ["int-primitive-array-serializer"] = SpecifyDetectedType(CreateArray(i => i)),
        ["long-primitive-array-serializer"] = SpecifyDetectedType(CreateArray(i => (long)i)),
        ["short-primitive-array-serializer"] = SpecifyDetectedType(CreateArray(i => (short)i)),
        ["string-array-serializer"] =
            SpecifyDetectedType(CreateArray(i => i.ToString(CultureInfo.InvariantCulture))),

        // CompositeTypeSerializerUpgradeTest, and the tests of the other serializers
        ["either-serializer"] = Specify(
            new EitherSerializer<string, int>(StringSerializer.Instance, IntSerializer.Instance),
            Either.Left<string, int>("ApacheFlink")),
        ["generic-array-serializer"] = Specify(
            new GenericArraySerializer<string>(StringSerializer.Instance), ["Apache", "Flink"]),
        ["enum-serializer"] = Specify(new EnumSerializer<TestEnum>(), TestEnum.EMMA),
        ["enum-serializerreconfig"] = Specify(
            new EnumSerializer<TestEnumSerializerReconfig>(), TestEnumSerializerReconfig.EMMA),
        ["list-serializer"] = Specify<IList<string>>(
            new ListSerializer<string>(StringSerializer.Instance), ["Apache", "Flink"]),
        ["map-serializer"] = Specify<IDictionary<int, string>>(
            new MapSerializer<int, string>(IntSerializer.Instance, StringSerializer.Instance),
            new Dictionary<int, string> { [0] = "0", [1] = "1", [2] = "2" }),
        ["set-serializer"] = Specify<ISet<string>>(
            new SetSerializer<string>(StringSerializer.Instance), new HashSet<string> { "Apache", "Flink" }),
        ["copyable-value-serializer"] = Specify(
            new CopyableValueSerializer<SimpleCopyable>(), new SimpleCopyable { Value = 123456 }),
        ["value-serializer"] = Specify(new ValueSerializer<NameValue>(), new NameValue { Name = "klion26" }),
        ["nullable-padded-serializer"] = Specify(CreateNullableSerializer(padded: true), null),
        ["nullable-not-padded-serializer"] = Specify(CreateNullableSerializer(padded: false), null),
        ["tuple-serializer"] = Specify(
            TupleSerializer<Tuple3<string, string, int>>.ForFields(
                StringSerializer.Instance, StringSerializer.Instance, IntSerializer.Instance),
            new Tuple3<string, string, int>("hello Gordon", "ciao", 14)),

        // PojoSerializerUpgradeTest
        ["pojo-serializer-identical-schema"] = SpecifyDetectedType(
            new StaticSchemaPojo { name = "Gordon", age = 27, favoriteColor = Color.BLUE }),
        ["pojo-serializer-with-modified-schema"] = SpecifyDetectedType(
            new TestPojoWithModifiedSchema { id = 911108, name = "Gordon", age = 27, height = 172.8 }),
        ["pojo-serializer-with-different-field-types"] = SpecifyDetectedType(
            new TestPojoWithDifferentFieldType { fieldValue = 911108 }),
        ["pojo-serializer-with-modified-schema-in-registered-subclass"] = SpecifyDetectedType<BasePojo>(
            new SublassPojo
            {
                baseFieldA = 911108,
                baseFieldB = "Gordon",
                subclassFieldC = true,
                subclassFieldD = 66.7,
            },
            typeof(SublassPojo)),
        ["pojo-serializer-with-different-field-types-in-registered-subclass"] =
            SpecifyDetectedType<StaticSchemaPojo>(
                new TestPojoSubclassWithDifferentFieldType
                {
                    name = "gt",
                    age = 7,
                    favoriteColor = Color.BLUE,
                    fieldValue = 911108,
                },
                typeof(TestPojoSubclassWithDifferentFieldType)),
        ["pojo-serializer-with-non-registered-subclass"] = SpecifyNonRegisteredSubclass(),
        ["pojo-serializer-with-new-registered-subclass"] = SpecifyNonRegisteredSubclass(),
        ["pojo-serializer-with-different-subclass-registration-order"] = SpecifyRegisteredSubclasses(),
        ["pojo-serializer-with-missing-registered-subclass"] = SpecifyRegisteredSubclasses(),
        ["pojo-serializer-with-new-and-missing-registered-subclasses"] = SpecifyRegisteredSubclasses(),
    };

    public static TheoryData<string> SpecificationNames => new(Specifications.Keys);

    [Theory]
    [MemberData(nameof(SpecificationNames))]
    public void TestReadDataOfFlink(string specification) =>
        Assert.All(
            DirectoriesBySpecification[specification],
            directory => Specifications[specification].AssertCompatible(directory));

    /// <summary>The number in this file has 39 digits, and a <c>decimal</c> can have 29 at most.</summary>
    [Fact]
    public void TestReadTooLongDecimalOfFlink() =>
        Assert.All(DirectoriesBySpecification["big-dec-serializer"], directory =>
        {
            BigDecSerializer serializer = BigDecSerializer.Instance;
            AssertSameSnapshot(serializer, directory);
            byte[] flinkData = File.ReadAllBytes(Path.Combine(directory, "test-data"));
            Assert.Throws<IOException>(() => Read(serializer, flinkData));
            Assert.Equal(flinkData, Copy(serializer, flinkData));
        });

    /// <summary>Flink 1.10 did not write the kind of a row. Since Flink 1.15, the snapshot tells whether the
    /// kinds are written.</summary>
    [Fact]
    public void TestReadRowsOfFlink() =>
        Assert.All(DirectoriesBySpecification["row-serializer"], directory =>
        {
            Version version = Version.Parse(Path.GetFileName(directory).Split('-')[^1]);
            bool withKind = version > new Version(1, 10);
            byte[] outerSnapshot =
                !withKind ? [0, 0, 0, 2]
                : version < new Version(1, 15) ? [0, 0, 0, 3]
                : [0, 0, 0, 4, 1];
            TypeSerializer<Row> serializer = new RowTypeInfo(
                    BasicTypeInfo.StringTypeInfo,
                    BasicTypeInfo.LongTypeInfo,
                    BasicTypeInfo.StringTypeInfo,
                    BasicTypeInfo.StringTypeInfo)
                .CreateSerializer(new SerializerConfigImpl());

            // the outer snapshot follows a magic number
            byte[] snapshot = WriteSnapshot(serializer.SnapshotConfiguration());
            int start = snapshot.AsSpan().IndexOf(new byte[] { 0x00, 0x0D, 0xE7, 0x04, 0, 0, 0, 4, 1 }) + 4;
            snapshot = [.. snapshot[..start], .. outerSnapshot, .. snapshot[(start + 5)..]];
            byte[] flinkSnapshotData = TranslateTypeNames(
                File.ReadAllBytes(Path.Combine(directory, "serializer-snapshot")), snapshot);
            Assert.Equal(snapshot, flinkSnapshotData);

            var flinkSnapshot = (TypeSerializerSnapshot<Row>)ReadSnapshot(flinkSnapshotData);
            TypeSerializerSchemaCompatibility<Row> compatibility =
                serializer.SnapshotConfiguration().ResolveSchemaCompatibility(flinkSnapshot);
            Assert.Equal(withKind, compatibility.IsCompatibleAsIs());
            Assert.Equal(!withKind, compatibility.IsCompatibleAfterMigration());

            byte[] flinkData = File.ReadAllBytes(Path.Combine(directory, "test-data"));
            Row row = Row.Of(null, 42L, "My string.", null);
            TypeSerializer<Row> restoredSerializer = flinkSnapshot.RestoreSerializer();
            Assert.Equal(row, Read(restoredSerializer, flinkData));
            Assert.Equal(flinkData, Write(restoredSerializer, row));
            Assert.Equal(flinkData, Copy(restoredSerializer, flinkData));
            Assert.Equal(withKind, flinkData.SequenceEqual(Write(serializer, row)));
        });

    [Fact]
    public void TestSpecificationsAreComplete() =>
        Assert.Equal(
            DirectoriesBySpecification.Select(directories => directories.Key).Order(),
            Specifications.Keys.Concat(OtherSpecifications).Order());

    private static string FindTestResources()
    {
        for (string? path = AppContext.BaseDirectory; path is not null; path = Path.GetDirectoryName(path))
        {
            string resources = Path.Combine(path, "flink-core", "src", "test", "resources");
            if (Directory.Exists(resources))
            {
                return resources;
            }
        }
        throw new DirectoryNotFoundException("The test needs the Java modules of this repository.");
    }

    // --------------------------------------------------------------------------------------------
    //  Comparison
    // --------------------------------------------------------------------------------------------

    private interface ISpecification
    {
        void AssertCompatible(string directory);
    }

    private sealed class Specification<T>(TypeSerializer<T> serializer, T record) : ISpecification
    {
        public void AssertCompatible(string directory)
        {
            // write the object first, because the snapshot of some serializers depends on it
            byte[] data = Write(serializer, record);
            byte[] flinkData =
                TranslateTypeNames(File.ReadAllBytes(Path.Combine(directory, "test-data")), data);
            Assert.Equal(data, flinkData);

            TypeSerializerSnapshot<T> flinkSnapshot = AssertSameSnapshot(serializer, directory);
            TypeSerializerSchemaCompatibility<T> compatibility =
                serializer.SnapshotConfiguration().ResolveSchemaCompatibility(flinkSnapshot);
            Assert.True(
                compatibility.IsCompatibleAsIs() || compatibility.IsCompatibleWithReconfiguredSerializer());

            TypeSerializer<T> restoredSerializer = flinkSnapshot.RestoreSerializer();
            Assert.Equal(record, Read(restoredSerializer, flinkData));
            Assert.Equal(flinkData, Write(restoredSerializer, record));
            Assert.Equal(flinkData, Copy(restoredSerializer, flinkData));
        }
    }

    /// <summary>Asserts that the port writes the same snapshot as Flink, and reads the one of
    /// Flink.</summary>
    private static TypeSerializerSnapshot<T> AssertSameSnapshot<T>(
        TypeSerializer<T> serializer, string directory)
    {
        byte[] snapshot = WriteSnapshot(serializer.SnapshotConfiguration());
        byte[] flinkSnapshot =
            TranslateTypeNames(File.ReadAllBytes(Path.Combine(directory, "serializer-snapshot")), snapshot);
        Assert.Equal(snapshot, flinkSnapshot);
        return (TypeSerializerSnapshot<T>)ReadSnapshot(flinkSnapshot);
    }

    /// <summary>Replaces the names of Java's classes by the ones that the port writes at the same places.
    /// They must be the same apart from their namespaces and outer classes.</summary>
    private static byte[] TranslateTypeNames(byte[] flinkData, byte[] data)
    {
        var flinkInput = new DataInputDeserializer(flinkData);
        var output = new DataOutputSerializer(data.Length + 1);
        var names = new List<(int Position, int AdditionalLength)>();
        while (flinkInput.Available > 0)
        {
            if (FindTypeName(data, output.Length) is string typeName)
            {
                string flinkTypeName = flinkInput.ReadUTF();
                Assert.Equal(
                    GetSimpleName(flinkTypeName), GetSimpleName(Type.GetType(typeName, throwOnError: true)!));
                names.Add((output.Length, typeName.Length - flinkTypeName.Length));
                output.WriteUTF(typeName);
            }
            else
            {
                output.WriteByte(flinkInput.ReadByte());
            }
        }

        // adjust the lengths of the parts that contain these names (the entries of a LinkedOptionalMap)
        byte[] translated = output.GetCopyOfBuffer();
        for (int i = 0; i + sizeof(int) <= Math.Min(data.Length, translated.Length); i++)
        {
            int length = BinaryPrimitives.ReadInt32BigEndian(data.AsSpan(i));
            int flinkLength = BinaryPrimitives.ReadInt32BigEndian(translated.AsSpan(i));
            int start = i + sizeof(int);
            if (length != flinkLength
                && length - flinkLength
                    == names.Where(name => name.Position >= start && name.Position < start + length)
                        .Sum(name => name.AdditionalLength))
            {
                BinaryPrimitives.WriteInt32BigEndian(translated.AsSpan(i), length);
            }
        }
        return translated;
    }

    /// <summary>The name at the given position ("Namespace.Type, Assembly" with its length before it), or
    /// null if there is something else.</summary>
    private static string? FindTypeName(byte[] data, int position)
    {
        if (position + 2 > data.Length)
        {
            return null;
        }
        ReadOnlySpan<byte> remaining = data.AsSpan(position + 2);
        int length = BinaryPrimitives.ReadUInt16BigEndian(data.AsSpan(position));
        string name = length <= remaining.Length ? Encoding.UTF8.GetString(remaining[..length]) : "";
        return Regex.IsMatch(name, @"^(FlinkNet|System)\..+, ") ? name : null;
    }

    /// <summary>The name of Java's class. Those for arrays have the type of the elements in their names,
    /// but the port has one class for all of them. The one for Either tells it from Scala's.</summary>
    private static string GetSimpleName(string flinkTypeName) =>
        Regex.Replace(
            flinkTypeName.Split('.', '$')[^1],
            "^[A-Z][a-z]+(?=PrimitiveArraySerializer)|^Java(?=EitherSerializer)",
            "");

    /// <summary>The name of the port's class. If a snapshot says that the values are converted (in this test
    /// <c>long?</c> to <c>long</c>), it is the name of the actual snapshot.</summary>
    private static string GetSimpleName(Type type) =>
        type.IsGenericType && type.GetGenericTypeDefinition() == typeof(ConvertingSerializerSnapshot<,,>)
            ? GetSimpleName(type.GetGenericArguments()[^1])
            : type.Name.Split('`')[0];

    // --------------------------------------------------------------------------------------------
    //  Specifications
    // --------------------------------------------------------------------------------------------

    private static Specification<T> Specify<T>(TypeSerializer<T> serializer, T record) =>
        new(serializer, record);

    private static Specification<T> SpecifyDetectedType<T>(T record, params Type[] registeredSubclasses)
    {
        var config = new SerializerConfigImpl();
        Array.ForEach(registeredSubclasses, config.RegisterPojoType);
        return Specify(TypeInformation.Of<T>().CreateSerializer(config), record);
    }

    private static Specification<StaticSchemaPojo> SpecifyNonRegisteredSubclass() =>
        SpecifyDetectedType<StaticSchemaPojo>(
            new StaticSchemaPojoSubclassA
            {
                name = "gt",
                age = 7,
                favoriteColor = Color.BLUE,
                subclassField = 911108,
            });

    private static Specification<StaticSchemaPojo> SpecifyRegisteredSubclasses() =>
        SpecifyDetectedType<StaticSchemaPojo>(
            new StaticSchemaPojoSubclassB
            {
                name = "gt",
                age = 7,
                favoriteColor = Color.BLUE,
                subclassField = true,
            },
            typeof(StaticSchemaPojoSubclassA),
            typeof(StaticSchemaPojoSubclassB));

    private static TypeSerializer<long?> CreateNullableSerializer(bool padded) =>
        NullableSerializer.Wrap(new ConvertingSerializer<long?, long>(LongSerializer.Instance), padded);

    private static T[] CreateArray<T>(Func<int, T> element) =>
        Enumerable.Range(0, 10).Select(element).ToArray();

    // --------------------------------------------------------------------------------------------
    //  Test types. Their fields and constants have the names from Java, since these are a part of the
    //  snapshots.
    // --------------------------------------------------------------------------------------------

    private enum TestEnum
    {
        FOO,
        BAR,
        PETER,
        PAULA,
        NATHANIEL,
        EMMA,
    }

    private enum TestEnumSerializerReconfig
    {
        FOO,
        BAR,
        PETER,
        NATHANIEL,
        EMMA,
        PAULA,
    }

    public enum Color
    {
        RED,
        BLUE,
        GREEN,
    }

    public record StaticSchemaPojo
    {
        public string? name;
        public int age;
        public Color favoriteColor;
        public bool married;
    }

    public record StaticSchemaPojoSubclassA : StaticSchemaPojo
    {
        public int subclassField;
    }

    public record StaticSchemaPojoSubclassB : StaticSchemaPojo
    {
        public bool subclassField;
    }

    public record TestPojoSubclassWithDifferentFieldType : StaticSchemaPojo
    {
        public int fieldValue;
    }

    public record TestPojoWithModifiedSchema
    {
        public int id;
        public string? name;
        public int age;
        public double height;
    }

    public record TestPojoWithDifferentFieldType
    {
        public int fieldValue;
    }

    public record BasePojo
    {
        public int baseFieldA;
        public string? baseFieldB;
    }

    public record SublassPojo : BasePojo
    {
        public bool subclassFieldC;
        public double subclassFieldD;
    }

    private sealed record SimpleCopyable : ICopyableValue<SimpleCopyable>
    {
        public long Value;

        public int BinaryLength => 8;

        public void CopyTo(SimpleCopyable target) => target.Value = Value;

        public SimpleCopyable Copy() => new() { Value = Value };

        public void Copy(IDataInputView source, IDataOutputView target) =>
            target.WriteLong(source.ReadLong());

        public void Write(IDataOutputView output) => output.WriteLong(Value);

        public void Read(IDataInputView input) => Value = input.ReadLong();
    }

    private sealed record NameValue : IValue
    {
        public string Name = "";

        public void Write(IDataOutputView output) => output.WriteUTF(Name);

        public void Read(IDataInputView input) => Name = input.ReadUTF();
    }
}
