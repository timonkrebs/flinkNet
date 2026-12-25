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

using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// A special type information signifying that the type extraction failed. It contains additional error
/// information.
///
/// <para>PORT NOTE: Java's class has no type parameter, and is cast to the type information of the missing
/// type. .NET checks such a cast, so the port needs the parameter.</para>
/// </summary>
/// <typeparam name="T">The type whose information is missing.</typeparam>
public class MissingTypeInfo<T> : TypeInformation<T>
{
    public MissingTypeInfo(string functionName)
        : this(functionName, new InvalidTypesException("An unknown error occurred."))
    {
    }

    public MissingTypeInfo(string functionName, InvalidTypesException typeException)
    {
        FunctionName = functionName;
        TypeException = typeException;
    }

    public string FunctionName { get; }

    public InvalidTypesException TypeException { get; }

    /// <inheritdoc/>
    public override bool IsBasicType => throw CreateException();

    /// <inheritdoc/>
    public override bool IsTupleType => throw CreateException();

    /// <inheritdoc/>
    public override int Arity => throw CreateException();

    /// <inheritdoc/>
    public override int TotalFields => throw CreateException();

    /// <inheritdoc/>
    public override Type TypeClass => throw CreateException();

    /// <inheritdoc/>
    public override bool IsKeyType => throw CreateException();

    /// <inheritdoc/>
    public override TypeSerializer<T> CreateSerializer(ISerializerConfig config) => throw CreateException();

    public override string ToString() => $"MissingTypeInfo<{FunctionName}, {TypeException.Message}>";

    public override bool Equals(object? obj) =>
        obj is MissingTypeInfo<T> other
            && other.CanEqual(this)
            && FunctionName == other.FunctionName
            && TypeException.Equals(other.TypeException);

    public override int GetHashCode() => HashCode.Combine(FunctionName, TypeException);

    /// <inheritdoc/>
    public override bool CanEqual(object obj) => obj is MissingTypeInfo<T>;

    private static NotSupportedException CreateException() =>
        new("The missing type information cannot be used as a type information.");
}
