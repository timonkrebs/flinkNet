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

namespace FlinkNet.Runtime.Io;

/// <summary>
/// A availability implementation for providing the helpful functions of resetting the available/unavailable
/// states.
///
/// <para>The methods that change the state are not thread safe, so the caller needs a lock. The state can be
/// read without one.</para>
/// </summary>
public sealed class AvailabilityHelper : IAvailabilityProvider
{
    /// <summary>The future to complete when the state changes, or null if the state is available.</summary>
    private volatile TaskCompletionSource? _unavailable = new();

    /// <summary>Returns a future that is completed when this object and the other future are
    /// available.</summary>
    public Task And(Task other) => IAvailabilityProvider.And(GetAvailableFuture(), other);

    /// <summary>Returns a future that is completed when both providers are available.</summary>
    public Task And(IAvailabilityProvider other) => And(other.GetAvailableFuture());

    /// <summary>Returns a future that is completed when this object or the other future is
    /// available.</summary>
    public Task Or(Task other) => IAvailabilityProvider.Or(GetAvailableFuture(), other);

    /// <summary>Returns a future that is completed when one of the providers is available.</summary>
    public Task Or(IAvailabilityProvider other) => Or(other.GetAvailableFuture());

    /// <summary>Judges to reset the current available state as unavailable.</summary>
    public void ResetUnavailable()
    {
        if (IsAvailable())
        {
            _unavailable = new TaskCompletionSource();
        }
    }

    /// <summary>Resets the constant completed <see cref="IAvailabilityProvider.Available"/> as the current
    /// state.</summary>
    public void ResetAvailable() => _unavailable = null;

    /// <summary>
    /// Resets the constant completed <see cref="IAvailabilityProvider.Available"/> as the current state.
    /// </summary>
    /// <returns>The previous future, which the caller has to complete without holding a lock, or null if the
    /// state was already available.</returns>
    public TaskCompletionSource? GetUnavailableToResetAvailable()
    {
        TaskCompletionSource? toNotify = _unavailable;
        _unavailable = null;
        return toNotify;
    }

    /// <summary>
    /// Creates a new uncompleted future as the current state.
    /// </summary>
    /// <returns>The previous future, which the caller has to complete without holding a lock, or null if the
    /// state was available.</returns>
    public TaskCompletionSource? GetUnavailableToResetUnavailable()
    {
        TaskCompletionSource? toNotify = _unavailable;
        _unavailable = new TaskCompletionSource();
        return toNotify;
    }

    public Task GetAvailableFuture() => _unavailable?.Task ?? IAvailabilityProvider.Available;

    /// <inheritdoc cref="IAvailabilityProvider.IsAvailable"/>
    public bool IsAvailable() => GetAvailableFuture().IsCompleted;

    /// <inheritdoc cref="IAvailabilityProvider.IsApproximatelyAvailable"/>
    public bool IsApproximatelyAvailable() => _unavailable is null;

    public override string ToString() => IsAvailable() ? "AVAILABLE" : "UNAVAILABLE";
}
