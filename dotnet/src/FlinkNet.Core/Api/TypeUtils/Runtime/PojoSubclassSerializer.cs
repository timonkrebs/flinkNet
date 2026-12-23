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
using FlinkNet.Util;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Serializes the objects of a subclass of a POJO with the serializer of the subclass.
///
/// <para>PORT NOTE: has no counterpart in Java, where the POJO serializer passes the objects to raw
/// serializers.</para>
/// </summary>
/// <typeparam name="T">The type of the POJO.</typeparam>
internal abstract class PojoSubclassSerializer<T>
    where T : class
{
    public abstract Type Subclass { get; }

    /// <summary>The name of the subclass in the serialized data.</summary>
    public abstract string SubclassName { get; }

    public abstract TypeSerializer Serializer { get; }

    public abstract PojoSubclassSerializer<T> Duplicate();

    public abstract T Copy(T from);

    /// <summary>Copies an object. Both have to be of the subclass.</summary>
    public abstract T Copy(T from, T reuse);

    public abstract void Serialize(T record, IDataOutputView target);

    /// <summary>Reads an object.</summary>
    /// <param name="reuse">The object to reuse. Has no effect if it is null or not of the
    /// subclass.</param>
    /// <param name="source">The input view from which to read the data.</param>
    public abstract T Deserialize(T? reuse, IDataInputView source);

    public abstract void Copy(IDataInputView source, IDataOutputView target);
}

/// <inheritdoc/>
/// <typeparam name="T">The type of the POJO.</typeparam>
/// <typeparam name="TSubclass">The subclass.</typeparam>
internal sealed class PojoSubclassSerializer<T, TSubclass> : PojoSubclassSerializer<T>
    where T : class
{
    private readonly TypeSerializer<TSubclass> _serializer;

    public PojoSubclassSerializer(TypeSerializer<TSubclass> serializer)
    {
        if (!typeof(T).IsAssignableFrom(typeof(TSubclass)))
        {
            throw new ArgumentException($"{typeof(TSubclass)} is not a subclass of {typeof(T)}.");
        }
        _serializer = serializer;
        SubclassName = InstantiationUtil.GetPortableTypeName(typeof(TSubclass));
    }

    public override Type Subclass => typeof(TSubclass);

    public override string SubclassName { get; }

    public override TypeSerializer Serializer => _serializer;

    public override PojoSubclassSerializer<T> Duplicate()
    {
        TypeSerializer<TSubclass> duplicate = _serializer.Duplicate();
        return ReferenceEquals(duplicate, _serializer)
            ? this
            : new PojoSubclassSerializer<T, TSubclass>(duplicate);
    }

    public override T Copy(T from) => (T)(object)_serializer.Copy((TSubclass)(object)from)!;

    public override T Copy(T from, T reuse) =>
        (T)(object)_serializer.Copy((TSubclass)(object)from, (TSubclass)(object)reuse)!;

    public override void Serialize(T record, IDataOutputView target) =>
        _serializer.Serialize((TSubclass)(object)record, target);

    public override T Deserialize(T? reuse, IDataInputView source) =>
        (T)(object)(reuse?.GetType() == typeof(TSubclass)
            ? _serializer.Deserialize((TSubclass)(object)reuse, source)
            : _serializer.Deserialize(source))!;

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        _serializer.Copy(source, target);
}
