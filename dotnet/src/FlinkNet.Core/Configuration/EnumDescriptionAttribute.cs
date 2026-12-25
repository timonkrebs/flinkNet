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
using FlinkNet.Configuration.Description;

namespace FlinkNet.Configuration;

/// <summary>
/// Describes an enum constant used in <see cref="ConfigOption{T}"/>s.
///
/// <para>For enums used as config options, this attribute can provide a description for each enum constant.
/// This will be used when generating documentation for config options to include a list of available values
/// alongside their respective descriptions.</para>
/// </summary>
/// <param name="text">The description, without links or code blocks.</param>
/// <seealso cref="DescribedEnum"/>
[PublicEvolving]
[AttributeUsage(AttributeTargets.Field)]
public class EnumDescriptionAttribute(string text) : Attribute
{
    /// <summary>
    /// The description for the enum constant.
    ///
    /// <para>If you want to include links or code blocks, override this property in a subclass, and use
    /// <see cref="TextElement.Wrap"/> to wrap multiple inline elements into a single one. More precisely,
    /// only an <see cref="IInlineElement"/> can be returned as block elements cannot be nested into a
    /// list.</para>
    /// </summary>
    public virtual IInlineElement Description => TextElement.Text(text);
}
