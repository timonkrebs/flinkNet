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
using FlinkNet.Core.Memory;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>Reads numbers into objects, and records how it creates and reads them. A zero is read as
/// null.</summary>
internal sealed class RecordingSerializer<T>(Action<T, int> setNumber) : TypeSerializer<T>
    where T : class, new()
{
    public List<string> Calls { get; } = [];

    public override bool IsImmutableType => false;

    public override TypeSerializer<T> Duplicate() => new RecordingSerializer<T>(setNumber);

    public override T CreateInstance()
    {
        Calls.Add("create");
        return new T();
    }

    public override T Copy(T from) => throw new NotSupportedException();

    public override T Copy(T from, T reuse) => throw new NotSupportedException();

    public override int Length => 4;

    public override void Serialize(T record, IDataOutputView target) => throw new NotSupportedException();

    public override T Deserialize(IDataInputView source)
    {
        Calls.Add("new");
        return Read(new T(), source);
    }

    public override T Deserialize(T reuse, IDataInputView source)
    {
        Calls.Add("reuse");
        return Read(reuse, source);
    }

    private T Read(T value, IDataInputView source)
    {
        int number = source.ReadInt();
        setNumber(value, number);
        return number == 0 ? null! : value;
    }

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        throw new NotSupportedException();

    public override bool Equals(object? obj) => obj is RecordingSerializer<T>;

    public override int GetHashCode() => 0;

    public override TypeSerializerSnapshot<T> SnapshotConfiguration() => throw new NotSupportedException();
}
