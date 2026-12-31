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
using System.Text;
using System.Text.RegularExpressions;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>
/// The files that earlier versions of Flink have written for Java's upgrade tests
/// (<c>src/test/resources</c> of its modules). For every specification of these tests and every version,
/// there is a serialized object and the snapshot of its serializer.
///
/// <para>The port must write the same bytes. Only the names of the classes are different, so the tests
/// replace those in the files. Then the port has to restore the serializer from Flink's snapshot, and to
/// read Flink's object with it.</para>
/// </summary>
internal static class FlinkSerializedData
{
    /// <summary>What Java's upgrade tests have serialized.</summary>
    public interface ISpecification
    {
        /// <summary>Compares the files of one version of Flink with what the port writes, and reads
        /// them.</summary>
        /// <param name="directory">The directory with the two files.</param>
        void AssertCompatible(string directory);
    }

    /// <summary>The directories of all versions, by the name of the specification.</summary>
    /// <param name="module">The module of Flink, such as <c>flink-core</c>.</param>
    public static ILookup<string, string> FindDirectories(string module) =>
        Directory.GetDirectories(FindTestResources(module))
            .Select(path => (path, match: Regex.Match(Path.GetFileName(path), @"^(.+)-\d+\.\d+$")))
            .Where(directory => directory.match.Success)
            .ToLookup(directory => directory.match.Groups[1].Value, directory => directory.path);

    private static string FindTestResources(string module)
    {
        for (string? path = AppContext.BaseDirectory; path is not null; path = Path.GetDirectoryName(path))
        {
            string resources = Path.Combine(path, module, "src", "test", "resources");
            if (Directory.Exists(resources))
            {
                return resources;
            }
        }
        throw new DirectoryNotFoundException("The test needs the Java modules of this repository.");
    }

    /// <param name="serializer">The serializer that Java's test uses.</param>
    /// <param name="record">The object that Java's test has written.</param>
    public static ISpecification Specify<T>(TypeSerializer<T> serializer, T record) =>
        new Specification<T>(serializer, record);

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
    public static TypeSerializerSnapshot<T> AssertSameSnapshot<T>(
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
    public static byte[] TranslateTypeNames(byte[] flinkData, byte[] data)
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
}
