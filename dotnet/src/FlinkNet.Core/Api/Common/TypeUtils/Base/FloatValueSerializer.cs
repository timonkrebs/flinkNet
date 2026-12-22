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

/// <summary>Type serializer for the mutable <see cref="FloatValue"/>, with the same wire format as
/// the serializer of the primitive.</summary>
[Internal]
public sealed class FloatValueSerializer : TypeSerializerSingleton<FloatValue>
{
    /// <summary>Sharable instance of the FloatValueSerializer.</summary>
    public static readonly FloatValueSerializer Instance = new();

    public override bool IsImmutableType => false;

    public override FloatValue CreateInstance() => new();

    public override FloatValue Copy(FloatValue from) => Copy(from, new FloatValue());

    public override FloatValue Copy(FloatValue from, FloatValue reuse)
    {
        reuse.SetValue(from.GetValue());
        return reuse;
    }

    public override int Length => 4;

    public override void Serialize(FloatValue record, IDataOutputView target) => record.Write(target);

    public override FloatValue Deserialize(IDataInputView source) => Deserialize(new FloatValue(), source);

    public override FloatValue Deserialize(FloatValue reuse, IDataInputView source)
    {
        reuse.Read(source);
        return reuse;
    }

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        target.WriteFloat(source.ReadFloat());

    public override TypeSerializerSnapshot<FloatValue> SnapshotConfiguration() =>
        new FloatValueSerializerSnapshot();

    // ------------------------------------------------------------------------

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class FloatValueSerializerSnapshot : SimpleTypeSerializerSnapshot<FloatValue>
    {
        public FloatValueSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
