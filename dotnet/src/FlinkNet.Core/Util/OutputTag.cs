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
using FlinkNet.Api.Common.TypeInfo;

namespace FlinkNet.Util;

/// <summary>
/// Non-generic base of <see cref="OutputTag{T}"/>, with everything that does not depend on the type of the
/// elements.
///
/// <para>PORT NOTE: stands in for Java's wildcard <c>OutputTag&lt;?&gt;</c>.</para>
/// </summary>
[PublicEvolving]
public abstract class OutputTag
{
    private protected OutputTag(string id)
    {
        ArgumentNullException.ThrowIfNull(id);
        if (id.Length == 0)
        {
            throw new ArgumentException("OutputTag id must not be empty.");
        }
        Id = id;
    }

    public string Id { get; }

    /// <summary>The type information for the side output.</summary>
    public abstract TypeInformation TypeInfo { get; }

    public static bool IsResponsibleFor(OutputTag? owner, OutputTag other) => other.Equals(owner);

    /// <summary>Tags are equal if they have the same id, even if their elements have different types. An id
    /// therefore stands for one side output of an operator.</summary>
    public override bool Equals(object? obj) =>
        ReferenceEquals(this, obj) || (obj is OutputTag other && Id == other.Id);

    public override int GetHashCode() => Id.GetHashCode();

    public override string ToString() => $"OutputTag({TypeInfo}, {Id})";

    /// <summary>Calls a visitor with the type of the elements, which the caller does not know.</summary>
    internal abstract TResult Accept<TResult>(IOutputTagVisitor<TResult> visitor);
}

/// <summary>
/// An <see cref="OutputTag{T}"/> is a typed and named tag to use for tagging side outputs of an operator.
///
/// <para>Example:</para>
/// <code><![CDATA[
/// var info = new OutputTag<Tuple2<string, long>>("late-data");
/// ]]></code>
///
/// <para>PORT NOTE: in Java, a tag has to be an anonymous subclass, <c>new
/// OutputTag&lt;...&gt;("late-data"){}</c>, or its type is erased. In .NET, the type exists at runtime. For
/// the same reason, the exception for an unsupported type is that of the type extraction, and not one that
/// asks for a subclass.</para>
/// </summary>
/// <typeparam name="T">the type of elements in the side-output stream.</typeparam>
[PublicEvolving]
public class OutputTag<T> : OutputTag
{
    /// <summary>Creates a new named <see cref="OutputTag{T}"/> with the given id.</summary>
    /// <param name="id">The id of the created <see cref="OutputTag{T}"/>.</param>
    /// <exception cref="Api.Common.Functions.InvalidTypesException">If the type information of
    /// <typeparamref name="T"/> cannot be determined. Specify it with the other constructor
    /// then.</exception>
    public OutputTag(string id)
        : base(id)
    {
        TypeInfo = TypeInformation.Of<T>();
    }

    /// <summary>Creates a new named <see cref="OutputTag{T}"/> with the given id and output
    /// <see cref="TypeInformation{T}"/>.</summary>
    /// <param name="id">The id of the created <see cref="OutputTag{T}"/>.</param>
    /// <param name="typeInfo">The type information for the side output.</param>
    public OutputTag(string id, TypeInformation<T> typeInfo)
        : base(id)
    {
        ArgumentNullException.ThrowIfNull(typeInfo);
        TypeInfo = typeInfo;
    }

    /// <inheritdoc/>
    public override TypeInformation<T> TypeInfo { get; }

    internal override TResult Accept<TResult>(IOutputTagVisitor<TResult> visitor) => visitor.Visit(this);
}

/// <summary>Does something that depends on the type of the elements in a side output, which is only known at
/// run time, see <see cref="OutputTag.Accept{TResult}"/>.</summary>
/// <typeparam name="TResult">The type of the result.</typeparam>
internal interface IOutputTagVisitor<out TResult>
{
    /// <typeparam name="T">The type of the elements.</typeparam>
    TResult Visit<T>(OutputTag<T> outputTag);
}
