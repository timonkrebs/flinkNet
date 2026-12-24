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

namespace FlinkNet.Util;

/// <summary>
/// Wrapper around an object representing either a success (with a given value) or a failure cause.
/// </summary>
/// <typeparam name="T">The type of the value.</typeparam>
public sealed class OptionalFailure<T>
{
    private readonly T _value;

    private readonly Exception? _failureCause;

    private OptionalFailure(T value, Exception? failureCause)
    {
        _value = value;
        _failureCause = failureCause;
    }

    public static OptionalFailure<T> Of(T value) => new(value, null);

    public static OptionalFailure<T> OfFailure(Exception failureCause)
    {
        ArgumentNullException.ThrowIfNull(failureCause);
        return new OptionalFailure<T>(default!, failureCause);
    }

    /// <returns>wrapped value returned by <paramref name="valueSupplier"/> or wrapped failure if
    /// <paramref name="valueSupplier"/> has thrown an <see cref="Exception"/>.</returns>
    public static OptionalFailure<T> CreateFrom(Func<T> valueSupplier)
    {
        try
        {
            return Of(valueSupplier());
        }
        catch (Exception e)
        {
            return OfFailure(e);
        }
    }

    /// <summary>
    /// Returns the stored value.
    ///
    /// <para>PORT NOTE: the value can be null, for which Java throws a
    /// <c>NullPointerException</c>.</para>
    /// </summary>
    /// <exception cref="FlinkException">Thrown with the failure cause if this is a failure.</exception>
    public T Get() => _failureCause is null ? _value : throw new FlinkException(_failureCause);

    /// <summary>Same as <see cref="Get"/> but throws a <see cref="FlinkRuntimeException"/>.</summary>
    public T GetUnchecked() =>
        _failureCause is null ? _value : throw new FlinkRuntimeException(_failureCause);

    /// <exception cref="InvalidOperationException">Thrown if this is not a failure.</exception>
    public Exception GetFailureCause() =>
        _failureCause ?? throw new InvalidOperationException("There is no failure, but a value.");

    public bool IsFailure => _failureCause is not null;

    public override bool Equals(object? obj) =>
        obj is OptionalFailure<T> other
            && EqualityComparer<T>.Default.Equals(_value, other._value)
            && Equals(_failureCause, other._failureCause);

    public override int GetHashCode() => HashCode.Combine(_value, _failureCause);

    public override string ToString() =>
        _failureCause is null
            ? "OptionalFailure{value=" + JavaPrimitives.DeepToString(_value) + ", failureCause=null}"
            : "OptionalFailure{value=null, failureCause=" + _failureCause.GetType() + ": "
                + _failureCause.Message + "}";
}
