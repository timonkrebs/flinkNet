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
using Xunit;

namespace FlinkNet.Tests.Runtime.State.Heap;

/// <summary>This serializer can be used to test serializer duplication. The serializer can be disabled.
/// Duplicates are still enabled, so we can check that serializers are duplicated.</summary>
internal sealed class TestDuplicateSerializer : TypeSerializer<int>
{
    private bool _disabled;

    public override bool IsImmutableType => true;

    public override TypeSerializer<int> Duplicate() => new TestDuplicateSerializer();

    public override int CreateInstance() => 0;

    public override int Copy(int from) => from;

    public override int Copy(int from, int reuse) => from;

    public override int Length => 4;

    public override void Serialize(int record, IDataOutputView target)
    {
        Assert.False(_disabled);
        target.WriteInt(record);
    }

    public override int Deserialize(IDataInputView source)
    {
        Assert.False(_disabled);
        return source.ReadInt();
    }

    public override int Deserialize(int reuse, IDataInputView source) => Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        Assert.False(_disabled);
        target.WriteInt(source.ReadInt());
    }

    public override bool Equals(object? obj) => obj is TestDuplicateSerializer;

    public override int GetHashCode() => GetType().GetHashCode();

    public void Disable() => _disabled = true;

    public override TypeSerializerSnapshot<int> SnapshotConfiguration() =>
        IntSerializer.Instance.SnapshotConfiguration();
}
