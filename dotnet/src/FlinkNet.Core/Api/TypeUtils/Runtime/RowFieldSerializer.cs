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

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>
/// Serializes the values of a field of a row with the serializer of the field.
///
/// <para>PORT NOTE: has no counterpart in Java, where the row serializer passes the values to raw
/// serializers. An error of this class also tells which field has the wrong type.</para>
/// </summary>
internal abstract class RowFieldSerializer
{
    public abstract TypeSerializer Serializer { get; }

    public abstract RowFieldSerializer Duplicate();

    public abstract object? Copy(object from);

    /// <summary>Copies a value.</summary>
    /// <param name="from">The value to copy.</param>
    /// <param name="reuse">The value to reuse. Has no effect if it is null or of another type.</param>
    public abstract object? Copy(object from, object? reuse);

    /// <exception cref="InvalidCastException">If the value is not of the type of the field.</exception>
    public abstract void Serialize(object value, IDataOutputView target);

    /// <summary>Reads a value.</summary>
    /// <param name="reuse">The value to reuse. Has no effect if it is null or of another type.</param>
    /// <param name="source">The input view from which to read the data.</param>
    public abstract object? Deserialize(object? reuse, IDataInputView source);

    public abstract void Copy(IDataInputView source, IDataOutputView target);
}

/// <inheritdoc/>
/// <typeparam name="TValue">The type that the serializer works on.</typeparam>
internal sealed class RowFieldSerializer<TValue>(int position, TypeSerializer<TValue> serializer)
    : RowFieldSerializer
{
    public override TypeSerializer Serializer => serializer;

    public override RowFieldSerializer Duplicate()
    {
        TypeSerializer<TValue> duplicate = serializer.Duplicate();
        return ReferenceEquals(duplicate, serializer)
            ? this
            : new RowFieldSerializer<TValue>(position, duplicate);
    }

    public override object? Copy(object from) => serializer.Copy(Cast(from));

    public override object? Copy(object from, object? reuse) =>
        reuse is TValue typedReuse ? serializer.Copy(Cast(from), typedReuse) : Copy(from);

    public override void Serialize(object value, IDataOutputView target) =>
        serializer.Serialize(Cast(value), target);

    public override object? Deserialize(object? reuse, IDataInputView source) =>
        reuse is TValue typedReuse
            ? serializer.Deserialize(typedReuse, source)
            : serializer.Deserialize(source);

    public override void Copy(IDataInputView source, IDataOutputView target) =>
        serializer.Copy(source, target);

    private TValue Cast(object value) =>
        value is TValue typedValue
            ? typedValue
            : throw new InvalidCastException(
                $"The field at position {position} is of type {value.GetType()}, but its serializer is for "
                    + $"{typeof(TValue)}.");
}
