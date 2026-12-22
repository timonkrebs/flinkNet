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

namespace FlinkNet.Configuration;

/// <summary>Helpers for code that applies the options of an <see cref="IReadableConfig"/>.</summary>
internal static class ReadableConfigExtensions
{
    /// <summary>
    /// Calls <paramref name="action"/> with the value of the option if the option is present, like
    /// Java's <c>getOptional(option).ifPresent(action)</c>.
    /// </summary>
    internal static void IfPresent<T>(
        this IReadableConfig config, ConfigOption<T> option, Action<T> action)
    {
        if (config.TryGet(option, out T? value))
        {
            action(value);
        }
    }
}
