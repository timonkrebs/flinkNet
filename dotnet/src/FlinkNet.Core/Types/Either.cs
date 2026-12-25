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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Util;

namespace FlinkNet.Types;

/// <summary>
/// This type represents a value of one of two possible types, Left or Right (a disjoint union), inspired
/// by Scala's Either type.
///
/// <para>PORT NOTE: <see cref="Left"/> and <see cref="Right"/> are the only subclasses. Java allows
/// others, which are neither left nor right and which its serializer does not restore.</para>
/// </summary>
/// <typeparam name="TLeft">the type of Left</typeparam>
/// <typeparam name="TRight">the type of Right</typeparam>
[Public]
[TypeInfo(typeof(EitherTypeInfoFactory<,>))]
public abstract class Either<TLeft, TRight>
{
    // supports object reuse: the instance of the other subclass that is used instead of this one if a
    // value of the other type has to be stored
    private Either<TLeft, TRight>? _counterpart;

    private Either()
    {
    }

    /// <summary>Retrieve the Left value of Either.</summary>
    /// <returns>the Left value</returns>
    /// <exception cref="InvalidOperationException">if called on a Right</exception>
    public abstract TLeft GetLeft();

    /// <summary>Retrieve the Right value of Either.</summary>
    /// <returns>the Right value</returns>
    /// <exception cref="InvalidOperationException">if called on a Left</exception>
    public abstract TRight GetRight();

    /// <summary>true if this is a Left value, false if this is a Right value</summary>
    public bool IsLeft => this is Left;

    /// <summary>true if this is a Right value, false if this is a Left value</summary>
    public bool IsRight => this is Right;

    public abstract override string ToString();

    /// <summary>Either this instance or its counterpart, whichever is a Left. Null if this is a Right
    /// without a counterpart.</summary>
    internal Left? ReusableLeft => (this as Left) ?? (_counterpart as Left);

    /// <summary>Either this instance or its counterpart, whichever is a Right. Null if this is a Left
    /// without a counterpart.</summary>
    internal Right? ReusableRight => (this as Right) ?? (_counterpart as Right);

    /// <summary>
    /// Utility function for <see cref="EitherSerializer{TLeft, TRight}"/> to support object reuse. To
    /// support object reuse both subclasses of Either contain a reference to an instance of the other type.
    ///
    /// <para>PORT NOTE: replaces Java's <c>obtainLeft</c> and <c>obtainRight</c>. These create the
    /// counterpart with a new instance of its type, which an abstract class or a record does not
    /// have.</para>
    /// </summary>
    /// <param name="counterpart">An instance of the other subclass.</param>
    /// <returns>The counterpart.</returns>
    internal Either<TLeft, TRight> SetCounterpart(Either<TLeft, TRight> counterpart)
    {
        _counterpart = counterpart;
        counterpart._counterpart = this;
        return counterpart;
    }

    /// <summary>A left value of <see cref="Either{TLeft, TRight}"/></summary>
    public sealed class Left : Either<TLeft, TRight>
    {
        private TLeft _value;

        public Left(TLeft value)
        {
            ArgumentNullException.ThrowIfNull(value);
            _value = value;
        }

        /// <summary>The encapsulated value.</summary>
        public TLeft Value
        {
            get => _value;
            set
            {
                ArgumentNullException.ThrowIfNull(value);
                _value = value;
            }
        }

        public override TLeft GetLeft() => _value;

        public override TRight GetRight() =>
            throw new InvalidOperationException("Cannot retrieve Right value on a Left");

        public override bool Equals(object? obj) =>
            obj is Left other && JavaEqualityComparer<TLeft>.Default.Equals(_value, other._value);

        public override int GetHashCode() => JavaPrimitives.ObjectHashCode(_value);

        public override string ToString() => "Left(" + JavaPrimitives.DeepToString(_value) + ")";
    }

    /// <summary>A right value of <see cref="Either{TLeft, TRight}"/></summary>
    public sealed class Right : Either<TLeft, TRight>
    {
        private TRight _value;

        public Right(TRight value)
        {
            ArgumentNullException.ThrowIfNull(value);
            _value = value;
        }

        /// <summary>The encapsulated value.</summary>
        public TRight Value
        {
            get => _value;
            set
            {
                ArgumentNullException.ThrowIfNull(value);
                _value = value;
            }
        }

        public override TLeft GetLeft() =>
            throw new InvalidOperationException("Cannot retrieve Left value on a Right");

        public override TRight GetRight() => _value;

        public override bool Equals(object? obj) =>
            obj is Right other && JavaEqualityComparer<TRight>.Default.Equals(_value, other._value);

        public override int GetHashCode() => JavaPrimitives.ObjectHashCode(_value);

        public override string ToString() => "Right(" + JavaPrimitives.DeepToString(_value) + ")";
    }
}

/// <summary>Creates instances of <see cref="Either{TLeft, TRight}"/>.</summary>
[Public]
public static class Either
{
    /// <summary>Create a Left value of Either</summary>
    public static Either<TLeft, TRight> Left<TLeft, TRight>(TLeft value) =>
        new Either<TLeft, TRight>.Left(value);

    /// <summary>Create a Right value of Either</summary>
    public static Either<TLeft, TRight> Right<TLeft, TRight>(TRight value) =>
        new Either<TLeft, TRight>.Right(value);
}
