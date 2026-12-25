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
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Core.Memory;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils.Runtime;

/// <summary>A <see cref="TypeSerializer{T}"/> for the <see cref="Either{TLeft, TRight}"/> type.</summary>
/// <typeparam name="TLeft">the Left value type</typeparam>
/// <typeparam name="TRight">the Right value type</typeparam>
[Internal]
public class EitherSerializer<TLeft, TRight> : TypeSerializer<Either<TLeft, TRight>>
{
    public EitherSerializer(TypeSerializer<TLeft> leftSerializer, TypeSerializer<TRight> rightSerializer)
    {
        ArgumentNullException.ThrowIfNull(leftSerializer);
        ArgumentNullException.ThrowIfNull(rightSerializer);
        LeftSerializer = leftSerializer;
        RightSerializer = rightSerializer;
    }

    // ------------------------------------------------------------------------
    //  Accessors
    // ------------------------------------------------------------------------

    public TypeSerializer<TRight> RightSerializer { get; }

    public TypeSerializer<TLeft> LeftSerializer { get; }

    // ------------------------------------------------------------------------
    //  TypeSerializer methods
    // ------------------------------------------------------------------------

    public override bool IsImmutableType => false;

    public override TypeSerializer<Either<TLeft, TRight>> Duplicate()
    {
        TypeSerializer<TLeft> duplicateLeft = LeftSerializer.Duplicate();
        TypeSerializer<TRight> duplicateRight = RightSerializer.Duplicate();
        return ReferenceEquals(LeftSerializer, duplicateLeft)
            && ReferenceEquals(RightSerializer, duplicateRight)
                ? this
                : new EitherSerializer<TLeft, TRight>(duplicateLeft, duplicateRight);
    }

    /// <inheritdoc/>
    /// <remarks>We arbitrarily always create a Right value instance. PORT NOTE: returns null if the
    /// serializer of the Right value has no instance either, as for an abstract class or a record. Java
    /// throws a <c>NullPointerException</c>.</remarks>
    public override Either<TLeft, TRight> CreateInstance() =>
        RightSerializer.CreateInstance() is { } right ? Either.Right<TLeft, TRight>(right) : null!;

    public override Either<TLeft, TRight> Copy(Either<TLeft, TRight> from)
    {
        ArgumentNullException.ThrowIfNull(from);
        return from.IsLeft
            ? Either.Left<TLeft, TRight>(LeftSerializer.Copy(from.GetLeft()))
            : Either.Right<TLeft, TRight>(RightSerializer.Copy(from.GetRight()));
    }

    public override Either<TLeft, TRight> Copy(Either<TLeft, TRight> from, Either<TLeft, TRight> reuse)
    {
        ArgumentNullException.ThrowIfNull(from);
        if (from.IsLeft && reuse?.ReusableLeft is { } left)
        {
            left.Value = LeftSerializer.Copy(from.GetLeft(), left.Value);
            return left;
        }
        if (from.IsRight && reuse?.ReusableRight is { } right)
        {
            right.Value = RightSerializer.Copy(from.GetRight(), right.Value);
            return right;
        }
        Either<TLeft, TRight> copy = Copy(from);
        return reuse?.SetCounterpart(copy) ?? copy;
    }

    public override int Length => -1;

    public override void Serialize(Either<TLeft, TRight> record, IDataOutputView target)
    {
        ArgumentNullException.ThrowIfNull(record);
        target.WriteBoolean(record.IsLeft);
        if (record.IsLeft)
        {
            LeftSerializer.Serialize(record.GetLeft(), target);
        }
        else
        {
            RightSerializer.Serialize(record.GetRight(), target);
        }
    }

    public override Either<TLeft, TRight> Deserialize(IDataInputView source) =>
        Deserialize(source, isLeft: source.ReadBoolean());

    private Either<TLeft, TRight> Deserialize(IDataInputView source, bool isLeft) =>
        isLeft
            ? Either.Left<TLeft, TRight>(LeftSerializer.Deserialize(source))
            : Either.Right<TLeft, TRight>(RightSerializer.Deserialize(source));

    public override Either<TLeft, TRight> Deserialize(Either<TLeft, TRight> reuse, IDataInputView source)
    {
        bool isLeft = source.ReadBoolean();
        if (isLeft && reuse?.ReusableLeft is { } left)
        {
            left.Value = LeftSerializer.Deserialize(left.Value, source);
            return left;
        }
        if (!isLeft && reuse?.ReusableRight is { } right)
        {
            right.Value = RightSerializer.Deserialize(right.Value, source);
            return right;
        }
        Either<TLeft, TRight> record = Deserialize(source, isLeft);
        return reuse?.SetCounterpart(record) ?? record;
    }

    public override void Copy(IDataInputView source, IDataOutputView target)
    {
        bool isLeft = source.ReadBoolean();
        target.WriteBoolean(isLeft);
        if (isLeft)
        {
            LeftSerializer.Copy(source, target);
        }
        else
        {
            RightSerializer.Copy(source, target);
        }
    }

    public override bool Equals(object? obj) =>
        obj is EitherSerializer<TLeft, TRight> other
            && LeftSerializer.Equals(other.LeftSerializer)
            && RightSerializer.Equals(other.RightSerializer);

    public override int GetHashCode() => 17 * LeftSerializer.GetHashCode() + RightSerializer.GetHashCode();

    // ------------------------------------------------------------------------
    // Serializer configuration snapshotting & compatibility
    // ------------------------------------------------------------------------

    public override TypeSerializerSnapshot<Either<TLeft, TRight>> SnapshotConfiguration() =>
        new EitherSerializerSnapshot<TLeft, TRight>(this);
}
