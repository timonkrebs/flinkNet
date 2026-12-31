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

using FlinkNet.Api.Common.State;

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>
/// Base class for TTL logic wrappers.
///
/// <para>PORT NOTE: Java's methods that take functions to read, update and clear the state are missing. In
/// .NET, calling them would create objects for each access.</para>
/// </summary>
/// <typeparam name="T">Type of originally wrapped object</typeparam>
public abstract class AbstractTtlDecorator<T>
{
    protected AbstractTtlDecorator(T original, StateTtlConfig config, ITtlTimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(original);
        ArgumentNullException.ThrowIfNull(config);
        ArgumentNullException.ThrowIfNull(timeProvider);
        Original = original;
        TimeProvider = timeProvider;
        UpdateTsOnRead = config.GetUpdateType() == StateTtlConfig.UpdateType.OnReadAndWrite;
        ReturnExpired =
            config.GetStateVisibility() == StateTtlConfig.StateVisibility.ReturnExpiredIfNotCleanedUp;
        Ttl = TtlUtils.GetMilliseconds(config.TimeToLive);
    }

    /// <summary>Wrapped original state handler.</summary>
    protected T Original { get; }

    protected ITtlTimeProvider TimeProvider { get; }

    /// <summary>Whether to renew expiration timestamp on state read.</summary>
    protected bool UpdateTsOnRead { get; }

    /// <summary>Whether to return expired values that are not cleaned up yet.</summary>
    protected bool ReturnExpired { get; }

    /// <summary>State value time to live in milliseconds.</summary>
    protected long Ttl { get; }

    protected bool IsExpired<TValue>(TtlValue<TValue> ttlValue) =>
        TtlUtils.IsExpired(ttlValue.LastAccessTimestamp, Ttl, TimeProvider.CurrentTimestamp);

    /// <summary>Whether the user can still see a value.</summary>
    protected bool IsVisible<TValue>(TtlValue<TValue> ttlValue) => ReturnExpired || !IsExpired(ttlValue);

    protected TtlValue<TValue> WrapWithTs<TValue>(TValue value) => new(value, TimeProvider.CurrentTimestamp);

    protected TtlValue<TValue> RewrapWithNewTs<TValue>(TtlValue<TValue> ttlValue) =>
        WrapWithTs(ttlValue.UserValue);
}
