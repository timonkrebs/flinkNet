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

using FlinkNet.Annotations;
using FlinkNet.Core.Memory;
using FlinkNet.Types;

namespace FlinkNet.Api.Common.TypeUtils.Base.Arrays;

/// <summary>A serializer for string arrays. Specialized for efficiency.</summary>
[Internal]
public sealed class StringArraySerializer : TypeSerializerSingleton<string?[]>
{
    private static readonly string?[] Empty = [];

    public static readonly StringArraySerializer Instance = new();

    public override bool IsImmutableType => false;

    public override string?[] CreateInstance() => Empty;

    public override string?[] Copy(string?[] from)
    {
        ArgumentNullException.ThrowIfNull(from);
        return from.AsSpan().ToArray();
    }

    public override string?[] Copy(string?[] from, string?[] reuse) => Copy(from);

    public override int Length => -1;

    public override void Serialize(string?[] record, IDataOutputView target)
    {
        ArgumentNullException.ThrowIfNull(record);

        target.WriteInt(record.Length);
        foreach (string? value in record)
        {
            StringValue.WriteString(value, target);
        }
    }

    public override string?[] Deserialize(IDataInputView source)
    {
        var array = new string?[source.ReadInt()];
        for (int i = 0; i < array.Length; i++)
        {
            array[i] = StringValue.ReadString(source);
        }
        return array;
    }

    public override string?[] Deserialize(string?[] reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        int length = source.ReadInt();
        target.WriteInt(length);
        for (int i = 0; i < length; i++)
        {
            StringValue.CopyString(source, target);
        }
    }

    public override TypeSerializerSnapshot<string?[]> SnapshotConfiguration() =>
        new StringArraySerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class StringArraySerializerSnapshot : SimpleTypeSerializerSnapshot<string?[]>
    {
        public StringArraySerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
