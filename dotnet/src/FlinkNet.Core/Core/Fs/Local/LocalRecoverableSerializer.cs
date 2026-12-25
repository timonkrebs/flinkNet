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
using FlinkNet.Annotations;
using FlinkNet.Core.Io;

namespace FlinkNet.Core.Fs.Local;

/// <summary>Simple serializer for the <see cref="LocalRecoverable"/>.</summary>
[Internal]
internal sealed class LocalRecoverableSerializer
    : ISimpleVersionedSerializer<IRecoverableWriter.ICommitRecoverable>,
        ISimpleVersionedSerializer<IRecoverableWriter.IResumeRecoverable>
{
    private const int MagicNumber = 0x1e744b57;

    /// <summary>The length of the magic number, the offset, and the lengths of the two paths.</summary>
    private const int HeaderLength = sizeof(int) + sizeof(long) + sizeof(int) + sizeof(int);

    /// <summary>Do not instantiate, use reusable <see cref="Instance"/> instead.</summary>
    private LocalRecoverableSerializer()
    {
    }

    public static LocalRecoverableSerializer Instance { get; } = new();

    public int Version => 1;

    public byte[] Serialize(IRecoverableWriter.ICommitRecoverable obj) => Serialize((LocalRecoverable)obj);

    public byte[] Serialize(IRecoverableWriter.IResumeRecoverable obj) => Serialize((LocalRecoverable)obj);

    IRecoverableWriter.ICommitRecoverable ISimpleVersionedSerializer<IRecoverableWriter.ICommitRecoverable>
        .Deserialize(int version, byte[] serialized) => Deserialize(version, serialized);

    IRecoverableWriter.IResumeRecoverable ISimpleVersionedSerializer<IRecoverableWriter.IResumeRecoverable>
        .Deserialize(int version, byte[] serialized) => Deserialize(version, serialized);

    private static byte[] Serialize(LocalRecoverable recoverable)
    {
        byte[] targetFile = Encoding.UTF8.GetBytes(recoverable.TargetFile);
        byte[] tempFile = Encoding.UTF8.GetBytes(recoverable.TempFile);
        var serialized = new byte[HeaderLength + targetFile.Length + tempFile.Length];

        Span<byte> output = serialized;
        BinaryPrimitives.WriteInt32LittleEndian(output, MagicNumber);
        BinaryPrimitives.WriteInt64LittleEndian(output[4..], recoverable.Offset);
        BinaryPrimitives.WriteInt32LittleEndian(output[12..], targetFile.Length);
        BinaryPrimitives.WriteInt32LittleEndian(output[16..], tempFile.Length);
        targetFile.CopyTo(output[HeaderLength..]);
        tempFile.CopyTo(output[(HeaderLength + targetFile.Length)..]);
        return serialized;
    }

    private static LocalRecoverable Deserialize(int version, byte[] serialized) =>
        version == 1
            ? DeserializeV1(serialized)
            : throw new IOException("Unrecognized version or corrupt state: " + version);

    private static LocalRecoverable DeserializeV1(ReadOnlySpan<byte> serialized)
    {
        if (BinaryPrimitives.ReadInt32LittleEndian(serialized) != MagicNumber)
        {
            throw new IOException("Corrupt data: Unexpected magic number.");
        }

        long offset = BinaryPrimitives.ReadInt64LittleEndian(serialized[4..]);
        int targetFileLength = BinaryPrimitives.ReadInt32LittleEndian(serialized[12..]);
        int tempFileLength = BinaryPrimitives.ReadInt32LittleEndian(serialized[16..]);
        string targetFile = Encoding.UTF8.GetString(serialized.Slice(HeaderLength, targetFileLength));
        string tempFile = Encoding.UTF8.GetString(
            serialized.Slice(HeaderLength + targetFileLength, tempFileLength));
        return new LocalRecoverable(targetFile, tempFile, offset);
    }
}
