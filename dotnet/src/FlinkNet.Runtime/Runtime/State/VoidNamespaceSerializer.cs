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
using FlinkNet.Core.Memory;

namespace FlinkNet.Runtime.State;

/// <summary>Serializer for <see cref="VoidNamespace"/>.</summary>
public sealed class VoidNamespaceSerializer : TypeSerializerSingleton<VoidNamespace>
{
    public static readonly VoidNamespaceSerializer Instance = new();

    public override bool IsImmutableType => true;

    public override VoidNamespace CreateInstance() => VoidNamespace.Instance;

    public override VoidNamespace Copy(VoidNamespace from) => VoidNamespace.Instance;

    public override VoidNamespace Copy(VoidNamespace from, VoidNamespace reuse) => VoidNamespace.Instance;

    /// <summary>
    /// The length of the data type.
    ///
    /// <para>As in Java, this is 0, although the serializer writes one byte. The format of savepoints depends
    /// on it: a key and a namespace of variable length are followed by the length of the key.</para>
    /// </summary>
    public override int Length => 0;

    public override void Serialize(VoidNamespace record, IDataOutputView target) =>
        // Make progress in the stream, write one byte.
        //
        // We could just skip writing anything here, because of the way this is used with the state backends,
        // but if it is ever used somewhere else (even though it is unlikely to happen), it would be a
        // problem.
        target.WriteByte(0);

    public override VoidNamespace Deserialize(IDataInputView source)
    {
        source.ReadByte();
        return VoidNamespace.Instance;
    }

    public override VoidNamespace Deserialize(VoidNamespace reuse, IDataInputView source) =>
        Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        target.WriteByte(source.ReadByte());

    public override TypeSerializerSnapshot<VoidNamespace> SnapshotConfiguration() =>
        new VoidNamespaceSerializerSnapshot();

    /// <summary>Serializer configuration snapshot for compatibility and format evolution.</summary>
    public sealed class VoidNamespaceSerializerSnapshot : SimpleTypeSerializerSnapshot<VoidNamespace>
    {
        public VoidNamespaceSerializerSnapshot()
            : base(() => Instance)
        {
        }
    }
}
