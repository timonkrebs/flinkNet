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

using System.Globalization;
using FlinkNet.Annotations;

namespace FlinkNet.Api.Common.Resources;

/// <summary>
/// Base class for resources one can specify. Notice that the value is limited to 8 digits after the decimal
/// point (further digits are cut off), and all the trailing zeros will be stripped for readability.
///
/// <para>PORT NOTE: the value is a <c>decimal</c> instead of a <c>BigDecimal</c>, so it is at most about
/// 7.9e28. A larger double becomes this maximum, because Flink uses <c>double.MaxValue</c> for an unlimited
/// resource. In Java, stripping the zeros of 10 results in <c>1E+1</c>; the port prints <c>10</c>.</para>
/// </summary>
/// <typeparam name="T">The class of the resource itself.</typeparam>
[Internal]
public abstract class Resource<T> : IComparable<T>
    where T : Resource<T>
{
    private const int MaxValueScale = 8;

    protected Resource(string name, double value)
        : this(name, ToDecimal(value))
    {
    }

    protected Resource(string name, decimal value)
    {
        ArgumentNullException.ThrowIfNull(name);
        decimal valueRoundDown = decimal.Round(value, MaxValueScale, MidpointRounding.ToZero);
        if (valueRoundDown < 0)
        {
            throw new ArgumentException("Resource value must be no less than 0");
        }

        Name = name;
        // a quotient of decimals has no more digits after the decimal point than it needs
        Value = valueRoundDown / 1.0000000000000000000000000000m;
    }

    public string Name { get; }

    public decimal Value { get; }

    public bool IsZero => Value == 0;

    /// <summary>Adds the value of the other resource to the value of this one.</summary>
    /// <exception cref="ArgumentException">If the other resource has another class or name.</exception>
    public T Merge(T other)
    {
        ArgumentNullException.ThrowIfNull(other);
        CheckSameResource(other, "Merge");
        return Create(Value + other.Value);
    }

    /// <summary>Subtracts the value of the other resource from the value of this one.</summary>
    /// <exception cref="ArgumentException">If the other resource has another class or name, or a larger
    /// value.</exception>
    public T Subtract(T other)
    {
        ArgumentNullException.ThrowIfNull(other);
        CheckSameResource(other, "Minus");
        if (Value < other.Value)
        {
            throw new ArgumentException("Try to subtract a larger resource from this one.");
        }
        return Create(Value - other.Value);
    }

    public T Multiply(decimal multiplier) => Create(Value * multiplier);

    public T Divide(decimal by) => Create(Value / by);

    public override bool Equals(object? o) =>
        ReferenceEquals(this, o)
            || (o is Resource<T> other
                && GetType() == o.GetType()
                && Name == other.Name
                && Value == other.Value);

    public override int GetHashCode() => HashCode.Combine(Name, Value);

    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"Resource({Name}: {Value})");

    /// <inheritdoc/>
    /// <exception cref="ArgumentException">If the other resource is null, or has another class or
    /// name.</exception>
    public int CompareTo(T? other)
    {
        if (other is null)
        {
            throw new ArgumentException("Cannot compare with null resources");
        }
        CheckSameResource(other, "Compare");
        return Value.CompareTo(other.Value);
    }

    /// <summary>Create a new instance of the sub resource.</summary>
    /// <param name="value">The value of the resource</param>
    /// <returns>A new instance of the sub resource</returns>
    protected abstract T Create(decimal value);

    private void CheckSameResource(T other, string operation)
    {
        if (GetType() != other.GetType())
        {
            throw new ArgumentException(operation + " with different resource type");
        }
        if (Name != other.Name)
        {
            throw new ArgumentException(operation + " with different resource name");
        }
    }

    // Like Java's BigDecimal.valueOf, this takes the shortest decimal number that identifies the double: 0.1
    // and not 0.1000000000000000055. A cast would round to 15 digits.
    private static decimal ToDecimal(double value)
    {
        if (!double.IsFinite(value))
        {
            throw new FormatException(
                "Infinite or NaN resource value: " + value.ToString(CultureInfo.InvariantCulture));
        }
        if (Math.Abs(value) >= (double)decimal.MaxValue)
        {
            return value > 0 ? decimal.MaxValue : decimal.MinValue;
        }
        string digits = value.ToString("R", CultureInfo.InvariantCulture);
        return decimal.Parse(digits, NumberStyles.Float, CultureInfo.InvariantCulture);
    }
}
