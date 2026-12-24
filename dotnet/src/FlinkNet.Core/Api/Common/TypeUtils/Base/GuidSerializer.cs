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
using FlinkNet.Annotations;
using FlinkNet.Core.Memory;

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>
/// Type serializer for <see cref="Guid"/>.
///
/// <para>PORT NOTE: has no counterpart in Java, where Flink uses Kryo for a <c>UUID</c>. The 16 bytes are
/// in the order in which a Guid is written as text.</para>
/// </summary>
[Internal]
public sealed class GuidSerializer : TypeSerializerSingleton<Guid>
{
    /// <summary>Sharable instance of the GuidSerializer.</summary>
    public static readonly GuidSerializer Instance = new();

    public override bool IsImmutableType => true;

    public override Guid CreateInstance() => Guid.Empty;

    public override Guid Copy(Guid from) => from;

    public override Guid Copy(Guid from, Guid reuse) => from;

    public override int Length => 16;

    public override void Serialize(Guid record, IDataOutputView target)
    {
        Span<byte> bytes = stackalloc byte[16];
        record.TryWriteBytes(bytes, bigEndian: true, out _);
        target.WriteLong(BinaryPrimitives.ReadInt64BigEndian(bytes));
        target.WriteLong(BinaryPrimitives.ReadInt64BigEndian(bytes[8..]));
    }

    public override Guid Deserialize(IDataInputView source)
    {
        Span<byte> bytes = stackalloc byte[16];
        BinaryPrimitives.WriteInt64BigEndian(bytes, source.ReadLong());
        BinaryPrimitives.WriteInt64BigEndian(bytes[8..], source.ReadLong());
        return new Guid(bytes, bigEndian: true);
    }

    public override Guid Deserialize(Guid reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        target.WriteLong(source.ReadLong());
        target.WriteLong(source.ReadLong());
    }

    public override TypeSerializerSnapshot<Guid> SnapshotConfiguration() =>
        new GuidSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class GuidSerializerSnapshot : SimpleTypeSerializerSnapshot<Guid>
    {
        public GuidSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
