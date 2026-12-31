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
using FlinkNet.Util;

namespace FlinkNet.Streaming.Runtime.StreamRecords;

/// <summary>
/// The part of a <see cref="StreamRecord{T}"/> that does not depend on the type of its value.
///
/// <para>PORT NOTE: stands in for Java's <c>StreamRecord&lt;?&gt;</c>.</para>
/// </summary>
[Internal]
public abstract class StreamRecord : StreamElement
{
    /// <summary>The timestamp of the record.</summary>
    private long _timestamp;

    private protected StreamRecord()
    {
    }

    /// <summary>The value wrapped in this stream value, without its type.</summary>
    public abstract object? UntypedValue { get; }

    /// <summary>The timestamp associated with this stream value in milliseconds.</summary>
    public long Timestamp => HasTimestamp ? _timestamp : long.MinValue;

    /// <summary>Whether this record has a timestamp.</summary>
    public bool HasTimestamp { get; private set; }

    public void SetTimestamp(long timestamp)
    {
        _timestamp = timestamp;
        HasTimestamp = true;
    }

    public void EraseTimestamp() => HasTimestamp = false;

    /// <summary>
    /// Copies this record into the given one. Uses the given value as its value, i.e., only copies timestamp
    /// fields.
    ///
    /// <para>PORT NOTE: the value can have another type. This is how an operator emits a result with the
    /// timestamp of its input. Java's <c>replace</c> puts the result into the record of the input instead,
    /// which can't hold values of another type in .NET.</para>
    /// </summary>
    /// <param name="value">The value of the target.</param>
    /// <param name="target">The record to change.</param>
    /// <returns>The target.</returns>
    public StreamRecord<TOut> CopyTo<TOut>(TOut value, StreamRecord<TOut> target)
    {
        target.Replace(value);
        ((StreamRecord)target)._timestamp = _timestamp;
        ((StreamRecord)target).HasTimestamp = HasTimestamp;
        return target;
    }
}

/// <summary>
/// One value in a data stream. This stores the value and an optional associated timestamp.
/// </summary>
/// <typeparam name="T">The type encapsulated with the stream record.</typeparam>
[Internal]
public sealed class StreamRecord<T> : StreamRecord
{
    /// <summary>Creates a new StreamRecord. The record does not have a timestamp.</summary>
    public StreamRecord(T value) => Value = value;

    /// <summary>
    /// Creates a new StreamRecord wrapping the given value. The timestamp is set to the given timestamp.
    /// </summary>
    /// <param name="value">The value to wrap in this <see cref="StreamRecord{T}"/></param>
    /// <param name="timestamp">The timestamp in milliseconds</param>
    public StreamRecord(T value, long timestamp)
    {
        Value = value;
        SetTimestamp(timestamp);
    }

    // ------------------------------------------------------------------------
    //  Accessors
    // ------------------------------------------------------------------------

    /// <summary>The value wrapped in this stream value.</summary>
    public T Value { get; private set; }

    /// <inheritdoc/>
    public override object? UntypedValue => Value;

    // ------------------------------------------------------------------------
    //  Updating
    // ------------------------------------------------------------------------

    /// <summary>Replaces the currently stored value by the given new value, while keeping the old
    /// timestamp.</summary>
    /// <param name="element">Element to set in this stream value</param>
    /// <returns>This record.</returns>
    public StreamRecord<T> Replace(T element)
    {
        Value = element;
        return this;
    }

    /// <summary>Replaces the currently stored value by the given new value and the currently stored timestamp
    /// with the new timestamp.</summary>
    /// <param name="value">The new value to wrap in this StreamRecord</param>
    /// <param name="timestamp">The new timestamp in milliseconds</param>
    /// <returns>This record.</returns>
    public StreamRecord<T> Replace(T value, long timestamp)
    {
        Value = value;
        SetTimestamp(timestamp);
        return this;
    }

    // ------------------------------------------------------------------------
    //  Copying
    // ------------------------------------------------------------------------

    /// <summary>Creates a copy of this stream record. Uses the copied value as the value for the new record,
    /// i.e., only copies timestamp fields.</summary>
    public StreamRecord<T> Copy(T valueCopy) => CopyTo(valueCopy, new StreamRecord<T>(valueCopy));

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj)
            || (obj is StreamRecord<T> that && HasTimestamp == that.HasTimestamp
                && Timestamp == that.Timestamp && Equals(Value, that.Value));

    public override int GetHashCode() =>
        (31 * (Value?.GetHashCode() ?? 0)) + (HasTimestamp ? JavaPrimitives.HashCode(Timestamp) : 0);

    public override string ToString() =>
        "Record @ " + (HasTimestamp ? Timestamp.ToString(CultureInfo.InvariantCulture) : "(undef)") + " : "
            + Value;
}
