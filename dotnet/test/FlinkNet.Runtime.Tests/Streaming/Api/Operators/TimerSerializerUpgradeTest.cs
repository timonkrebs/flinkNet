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

using System.Text;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Core.Memory;
using FlinkNet.Streaming.Api.Operators;
using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Streaming.Api.Operators;

/// <summary>State migration test for <see cref="TimerSerializer{TKey, TNamespace}"/>. It reads the files that
/// earlier versions of Flink have written for Java's test.</summary>
public class TimerSerializerUpgradeTest
{
    private static readonly TimerSerializer<string, int> Serializer =
        new(StringSerializer.Instance, IntSerializer.Instance);

    private static readonly TimerHeapInternalTimer<string, int> Timer = new(12345, "key", 678);

    public static TheoryData<string> Directories =>
        new(Directory.GetDirectories(FindTestResources(), "timer-serializer-*").Select(Path.GetFileName)!);

    [Theory]
    [MemberData(nameof(Directories))]
    public void TestTimerSerializer(string directory)
    {
        byte[] flinkData = ReadFile(directory, "test-data");
        var output = new DataOutputSerializer(64);
        Serializer.Serialize(Timer, output);
        Assert.Equal(flinkData, output.GetCopyOfBuffer());

        // The port writes the names of its own classes, but apart from that the same.
        byte[] flinkSnapshot = ReplaceTypeNames(
            ReadFile(directory, "serializer-snapshot"),
            ("org.apache.flink.streaming.api.operators.TimerSerializerSnapshot",
                typeof(TimerSerializerSnapshot<string, int>)),
            ("org.apache.flink.api.common.typeutils.base.StringSerializer$StringSerializerSnapshot",
                StringSerializer.Instance.SnapshotConfiguration().GetType()),
            ("org.apache.flink.api.common.typeutils.base.IntSerializer$IntSerializerSnapshot",
                IntSerializer.Instance.SnapshotConfiguration().GetType()));
        var restoredSnapshot = (TypeSerializerSnapshot<TimerHeapInternalTimer<string, int>>)
            TypeSerializerSnapshotSerializationUtil.ReadSerializerSnapshot(
                new DataInputDeserializer(flinkSnapshot));

        Assert.True(Serializer
            .SnapshotConfiguration()
            .ResolveSchemaCompatibility(restoredSnapshot)
            .IsCompatibleAsIs());
        TypeSerializer<TimerHeapInternalTimer<string, int>> restoredSerializer =
            restoredSnapshot.RestoreSerializer();
        Assert.Equal(Serializer, restoredSerializer);
        Assert.Equal(Timer, restoredSerializer.Deserialize(new DataInputDeserializer(flinkData)));
    }

    [Fact]
    public void ThereAreFilesOfAllVersions() => Assert.InRange(Directories.Count, 13, int.MaxValue);

    private static byte[] ReadFile(string directory, string file) =>
        File.ReadAllBytes(Path.Combine(FindTestResources(), directory, file));

    private static byte[] ReplaceTypeNames(byte[] data, params (string FlinkName, Type Type)[] names)
    {
        foreach ((string flinkName, Type type) in names)
        {
            var flinkBytes = new DataOutputSerializer(128);
            flinkBytes.WriteUTF(flinkName);
            var bytes = new DataOutputSerializer(128);
            InstantiationUtil.WriteTypeName(bytes, type);

            int position = data.AsSpan().IndexOf(flinkBytes.GetCopyOfBuffer());
            Assert.True(position >= 0, $"{flinkName} is not in {Encoding.UTF8.GetString(data)}");
            int end = position + flinkBytes.Length;
            data = [.. data[..position], .. bytes.GetCopyOfBuffer(), .. data[end..]];
        }
        return data;
    }

    private static string FindTestResources()
    {
        for (string? path = AppContext.BaseDirectory; path is not null; path = Path.GetDirectoryName(path))
        {
            string resources = Path.Combine(path, "flink-runtime", "src", "test", "resources");
            if (Directory.Exists(resources))
            {
                return resources;
            }
        }
        throw new DirectoryNotFoundException("The test needs the Java modules of this repository.");
    }
}
