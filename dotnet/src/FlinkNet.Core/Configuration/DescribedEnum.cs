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

using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Configuration.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// Gives access to the descriptions of enum constants used in <see cref="ConfigOption{T}"/>s.
///
/// <para>PORT NOTE: Java's <c>DescribedEnum</c> is an interface with this method. A C# enum cannot implement
/// an interface, so its constants have an <see cref="EnumDescriptionAttribute"/> instead.</para>
/// </summary>
[PublicEvolving]
public static class DescribedEnum
{
    /// <summary>Returns the description for the enum constant, or null if it has none.</summary>
    public static IInlineElement? GetDescription(this Enum value)
    {
        ArgumentNullException.ThrowIfNull(value);
        return value.GetType()
            .GetField(value.ToString())
            ?.GetCustomAttribute<EnumDescriptionAttribute>()
            ?.Description;
    }
}
