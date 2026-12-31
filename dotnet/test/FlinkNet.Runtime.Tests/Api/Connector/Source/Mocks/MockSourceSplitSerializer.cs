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

using FlinkNet.Core.Io;

namespace FlinkNet.Tests.Api.Connector.Source.Mocks;

/// <summary>The serializer for <see cref="MockSourceSplit"/>.</summary>
public sealed class MockSourceSplitSerializer : ISimpleVersionedSerializer<MockSourceSplit>
{
    public int Version => 0;

    public byte[] Serialize(MockSourceSplit split)
    {
        var stream = new MemoryStream();
        using (var writer = new BinaryWriter(stream))
        {
            writer.Write(split.Id);
            writer.Write(split.Index);
            writer.Write(split.EndIndex);
            foreach (int record in split.Records)
            {
                writer.Write(record);
            }
        }
        return stream.ToArray();
    }

    public MockSourceSplit Deserialize(int version, byte[] serialized)
    {
        if (version != Version)
        {
            throw new IOException($"Unknown version {version}");
        }

        using var reader = new BinaryReader(new MemoryStream(serialized));
        var split = new MockSourceSplit(reader.ReadInt32(), reader.ReadInt32(), reader.ReadInt32());
        while (reader.BaseStream.Position < serialized.Length)
        {
            split.AddRecord(reader.ReadInt32());
        }
        return split;
    }
}
