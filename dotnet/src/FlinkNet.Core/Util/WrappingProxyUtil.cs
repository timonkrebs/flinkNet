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

namespace FlinkNet.Util;

/// <summary>Utilities for working with <see cref="IWrappingProxy{T}"/>.</summary>
[Internal]
public static class WrappingProxyUtil
{
    [VisibleForTesting]
    internal const int SafetyNetMaxIterations = 128;

    /// <summary>
    /// Expects a proxy, and returns the unproxied delegate.
    /// </summary>
    /// <param name="wrappingProxy">The initial proxy.</param>
    /// <typeparam name="T">The type of the delegate. Note that all proxies in the chain must be
    /// assignable to T.</typeparam>
    /// <returns>The unproxied delegate, or null if there is no proxy.</returns>
    public static T? StripProxy<T>(IWrappingProxy<T>? wrappingProxy)
        where T : class
    {
        T? wrapped = wrappingProxy?.WrappedDelegate;

        int proxiesStripped = 0;
        while (wrapped is IWrappingProxy<T> proxy)
        {
            if (++proxiesStripped >= SafetyNetMaxIterations)
            {
                throw new ArgumentException(
                    $"Already stripped {SafetyNetMaxIterations} proxies. "
                        + "Are there loops in the object graph?",
                    nameof(wrappingProxy));
            }
            wrapped = proxy.WrappedDelegate;
        }
        return wrapped;
    }
}
