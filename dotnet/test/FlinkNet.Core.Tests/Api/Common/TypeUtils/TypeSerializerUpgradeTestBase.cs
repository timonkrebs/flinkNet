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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Tests.TestUtils.Migration;
using Xunit;
using static FlinkNet.Tests.Api.Common.TypeUtils.SerializerTestUtils;

namespace FlinkNet.Tests.Api.Common.TypeUtils;

/// <summary>
/// A test base for testing <see cref="TypeSerializer{T}"/> upgrades.
///
/// <para>PORT NOTE: Java reads files that earlier versions of Flink have written, which
/// <see cref="FlinkSerializedDataTest"/> compares with the data of the port. Here, the tests write the data
/// themselves. In Java, the two versions of a class have the same name, and are loaded by different class
/// loaders. Here, they have the same name, too, but are nested in a class <c>Version1</c> and a class
/// <c>Version2</c>. The test replaces the names in the written data.</para>
/// </summary>
public abstract class TypeSerializerUpgradeTestBase
{
    /// <summary>The compatibility of an upgraded serializer with the one that wrote the
    /// data.</summary>
    protected enum Compatibility
    {
        AsIs,
        AfterMigration,
        WithReconfiguredSerializer,
        Incompatible,
    }

    /// <summary>Asserts that data that a serializer has written can be read after an upgrade.</summary>
    /// <param name="priorSerializer">The serializer before the upgrade.</param>
    /// <param name="testData">The object that this serializer writes.</param>
    /// <param name="upgradedSerializer">The serializer after the upgrade.</param>
    /// <param name="expectedCompatibility">The expected compatibility.</param>
    /// <param name="expectedData">What the object is after the upgrade.</param>
    /// <param name="newData">Another object, with a value in every field.</param>
    /// <typeparam name="TPrevious">The type before the upgrade.</typeparam>
    /// <typeparam name="T">The type after the upgrade.</typeparam>
    protected static void AssertUpgrade<TPrevious, T>(
        TypeSerializer<TPrevious> priorSerializer,
        TPrevious testData,
        TypeSerializer<T> upgradedSerializer,
        Compatibility expectedCompatibility,
        T expectedData,
        T newData)
    {
        // write the test data first, because the snapshot of some serializers depends on it
        byte[] data = Upgrade(Write(priorSerializer, testData));
        byte[] snapshotData = Upgrade(WriteSnapshot(priorSerializer.SnapshotConfiguration()));
        var snapshot = (TypeSerializerSnapshot<T>)ReadSnapshot(snapshotData);

        TypeSerializerSchemaCompatibility<T> compatibility =
            upgradedSerializer.SnapshotConfiguration().ResolveSchemaCompatibility(snapshot);
        Assert.Equal(
            expectedCompatibility,
            compatibility.IsCompatibleAsIs() ? Compatibility.AsIs
                : compatibility.IsCompatibleAfterMigration() ? Compatibility.AfterMigration
                : compatibility.IsCompatibleWithReconfiguredSerializer()
                    ? Compatibility.WithReconfiguredSerializer
                : Compatibility.Incompatible);
        if (compatibility.IsIncompatible())
        {
            return;
        }

        AssertSerializerIsValid(snapshot.RestoreSerializer(), data, expectedData);

        TypeSerializer<T> serializer = compatibility.IsCompatibleWithReconfiguredSerializer()
            ? compatibility.GetReconfiguredSerializer()
            : upgradedSerializer;
        if (compatibility.IsCompatibleAfterMigration())
        {
            data = Write(serializer, Read(snapshot.RestoreSerializer(), data));
        }
        AssertSerializerIsValid(serializer, data, expectedData);
        AssertSerializerIsValid(serializer, Write(serializer, newData), newData);
    }

    private static byte[] Upgrade(byte[] data)
    {
        BinaryReplacement.Replace(data, "+Version1+", "+Version2+");
        return data;
    }

    /// <summary>
    /// Asserts that a serializer is valid, given serialized data. A serializer is valid, iff:
    ///
    /// <list type="number">
    /// <item><description>The serializer can read and then write again the given serialized
    /// data.</description></item>
    /// <item><description>The serializer can produce a serializer snapshot which can be written and then
    /// read back again.</description></item>
    /// <item><description>The serializer's produced snapshot is capable of creating a restore
    /// serializer.</description></item>
    /// <item><description>The restore serializer created from the serializer snapshot can read and then
    /// write again data written by step 1. The same goes for its duplicate.</description></item>
    /// </list>
    /// </summary>
    private static void AssertSerializerIsValid<T>(TypeSerializer<T> serializer, byte[] data, T expected)
    {
        data = ReadAndThenWrite(serializer);
        TypeSerializerSnapshot<T> snapshot = WriteAndReadSnapshot(serializer);
        data = ReadAndThenWrite(snapshot.RestoreSerializer());
        ReadAndThenWrite(snapshot.RestoreSerializer().Duplicate());

        byte[] ReadAndThenWrite(TypeSerializer<T> serializerUnderTest)
        {
            T record = Read(serializerUnderTest, data);
            Assert.Equal(expected, record);
            Assert.Equal(expected, serializerUnderTest.Copy(record));
            return Write(serializerUnderTest, record);
        }
    }
}
