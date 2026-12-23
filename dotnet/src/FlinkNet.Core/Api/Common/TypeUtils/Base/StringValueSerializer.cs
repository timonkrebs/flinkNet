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

namespace FlinkNet.Api.Common.TypeUtils.Base;

/// <summary>Type serializer for the mutable <see cref="StringValue"/>. The bytes differ from those
/// of the <see cref="StringSerializer"/>, which can also write null.</summary>
[Internal]
public sealed class StringValueSerializer : TypeSerializerSingleton<StringValue>
{
    /// <summary>Sharable instance of the StringValueSerializer.</summary>
    public static readonly StringValueSerializer Instance = new();

    // for copying serialized values, which neither uses nor changes its content
    private static readonly StringValue Copier = new();

    public override bool IsImmutableType => false;

    public override StringValue CreateInstance() => new();

    public override StringValue Copy(StringValue from) => Copy(from, new StringValue());

    public override StringValue Copy(StringValue from, StringValue reuse)
    {
        reuse.SetValue(from);
        return reuse;
    }

    public override int Length => -1;

    public override void Serialize(StringValue record, IDataOutputView target) => record.Write(target);

    public override StringValue Deserialize(IDataInputView source) => Deserialize(new StringValue(), source);

    public override StringValue Deserialize(StringValue reuse, IDataInputView source)
    {
        reuse.Read(source);
        return reuse;
    }

    public override void Copy(IDataInputView source, IDataOutputView target) => Copier.Copy(source, target);

    public override TypeSerializerSnapshot<StringValue> SnapshotConfiguration() =>
        new StringValueSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class StringValueSerializerSnapshot : SimpleTypeSerializerSnapshot<StringValue>
    {
        public StringValueSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
