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
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Core.Memory;
using Xunit;

namespace FlinkNet.Tests.Api.Common.TypeUtils.Base;

/// <summary>Tests the format of the snapshots of collections and of the
/// <see cref="NullableSerializer{T}"/>. It is that of Java, except for the names of classes.</summary>
public class CollectionSerializerSnapshotTest
{
    private static readonly TypeSerializer<int> Element = IntSerializer.Instance;

    [Fact]
    public void TestFormat()
    {
        AssertFormat(new ListSerializer<int>(Element), version: 1, "", Element);
        AssertFormat(
            new MapSerializer<string, int>(StringSerializer.Instance, Element),
            version: 1, "", StringSerializer.Instance, Element);
        AssertFormat(new SetSerializer<int>(Element), version: 1, "", Element);

        // these also contain the length of the padding
        AssertFormat(NullableSerializer.Wrap(Element, true), version: 2, "00000004", Element);
        AssertFormat(NullableSerializer.Wrap(Element, false), version: 2, "00000000", Element);
    }

    private static void AssertFormat<T>(
        TypeSerializer<T> serializer,
        int version,
        string outerData,
        params TypeSerializer[] nestedSerializers)
    {
        var expected = new DataOutputSerializer(64);
        expected.WriteInt(911108);
        expected.WriteInt(version);
        expected.Write(Convert.FromHexString(outerData));
        expected.WriteInt(1333245);
        expected.WriteInt(1);
        expected.WriteInt(nestedSerializers.Length);
        foreach (TypeSerializer nestedSerializer in nestedSerializers)
        {
            TypeSerializerSnapshot.WriteVersionedSnapshot(
                expected, nestedSerializer.UntypedSnapshotConfiguration());
        }

        TypeSerializerSnapshot<T> snapshot = serializer.SnapshotConfiguration();
        var output = new DataOutputSerializer(64);
        snapshot.WriteSnapshot(output);

        Assert.Equal(3, snapshot.CurrentVersion);
        Assert.Equal(expected.GetCopyOfBuffer(), output.GetCopyOfBuffer());
    }
}
