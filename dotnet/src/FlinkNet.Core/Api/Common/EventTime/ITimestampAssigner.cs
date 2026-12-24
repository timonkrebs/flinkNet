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

namespace FlinkNet.Api.Common.EventTime;

/// <summary>
/// An <c>ITimestampAssigner</c> assigns event time timestamps to elements. These timestamps are used by all
/// functions that operate on event time, for example event time windows.
///
/// <para>Timestamps can be an arbitrary <c>long</c> value, but all built-in implementations represent it as
/// the milliseconds since the Epoch (midnight, January 1, 1970 UTC), the same way as
/// <see cref="DateTimeOffset.ToUnixTimeMilliseconds"/> does it.</para>
///
/// <para>PORT NOTE: Java's <c>SerializableTimestampAssigner</c>, which is also <c>Serializable</c>, is left
/// out, since there is no such interface in .NET.</para>
/// </summary>
/// <typeparam name="T">The type of the elements to which this assigner assigns timestamps.</typeparam>
[Public]
public interface ITimestampAssigner<T>
{
    /// <summary>
    /// Assigns a timestamp to an element, in milliseconds since the Epoch. This is independent of any
    /// particular time zone or calendar.
    ///
    /// <para>The method is passed the previously assigned timestamp of the element. That previous timestamp
    /// may have been assigned from a previous assigner. If the element did not carry a timestamp before,
    /// this value is <see cref="TimestampAssigner.NoTimestamp"/> (= <see cref="long.MinValue"/>).</para>
    /// </summary>
    /// <param name="element">The element that the timestamp will be assigned to.</param>
    /// <param name="recordTimestamp">The current internal timestamp of the element, or a negative value, if
    /// no timestamp has been assigned yet.</param>
    /// <returns>The new timestamp.</returns>
    long ExtractTimestamp(T element, long recordTimestamp);
}

/// <summary>The constant of Java's <c>TimestampAssigner</c>, which is not generic in .NET.</summary>
[Public]
public static class TimestampAssigner
{
    /// <summary>The value that is passed to <see cref="ITimestampAssigner{T}.ExtractTimestamp"/> when there
    /// is no previous timestamp attached to the record.</summary>
    public const long NoTimestamp = long.MinValue;
}
