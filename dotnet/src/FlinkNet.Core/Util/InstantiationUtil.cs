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

using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Core.Memory;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Util;

/// <summary>
/// Utility methods for persisting and resolving type names, for creating instances of the types, and for
/// copying objects.
///
/// <para>PORT NOTE: covers the parts of Java's <c>InstantiationUtil</c> that don't depend on Java
/// serialization (<c>resolveClassByName</c>, <c>instantiate</c>), and <c>clone</c>, which works without it
/// here. Java persists bare class names; the CLR equivalent is a
/// namespace-qualified name plus a <em>simple</em> assembly name, applied recursively to generic
/// arguments. Assembly version, culture and public key token are deliberately omitted: the
/// runtime refuses to bind an assembly older than a requested version, so persisting versions
/// would make snapshots written by a newer build unreadable after a rollback.</para>
/// </summary>
[Internal]
public static class InstantiationUtil
{
    /// <summary>
    /// Returns a version-independent, assembly-qualified name of the given type, e.g.
    /// <c>System.Collections.Generic.List`1[[System.String, System.Private.CoreLib]],
    /// System.Private.CoreLib</c>. The name resolves via <see cref="Type.GetType(string)"/>.
    /// </summary>
    public static string GetPortableTypeName(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return QualifiedName(type) + ", " + type.Assembly.GetName().Name;
    }

    /// <summary>Writes the portable name of the given type (see
    /// <see cref="GetPortableTypeName"/>) in modified UTF-8.</summary>
    public static void WriteTypeName(IDataOutputView output, Type type) =>
        output.WriteUTF(GetPortableTypeName(type));

    /// <summary>
    /// Reads a type name written by <see cref="WriteTypeName"/> and resolves it. Names carrying
    /// full assembly identities also resolve.
    /// </summary>
    /// <exception cref="IOException">If the type cannot be found in the current runtime.</exception>
    public static Type ResolveTypeByName(IDataInputView input) => ResolveTypeByName(input.ReadUTF());

    /// <summary>Resolves a type name returned by <see cref="GetPortableTypeName"/>.</summary>
    /// <exception cref="IOException">If the type cannot be found in the current runtime.</exception>
    public static Type ResolveTypeByName(string typeName)
    {
        try
        {
            return Type.GetType(typeName, throwOnError: true)!;
        }
        catch (Exception e) when (IsTypeNotFound(e))
        {
            throw new IOException(
                "Could not find class '" + typeName + "' in the current runtime.", e);
        }
    }

    /// <summary>
    /// Reads a type name written by <see cref="WriteTypeName"/> and checks that it is the name of
    /// the expected type. Snapshots of generic serializers use this for the type names that Java
    /// restores its serializers from: here, the type is already known from the type parameter.
    /// </summary>
    /// <exception cref="IOException">If the name is that of another type, or if the type cannot be
    /// found in the current runtime.</exception>
    public static void CheckTypeName(IDataInputView input, Type expectedType)
    {
        Type type = ResolveTypeByName(input);
        if (type != expectedType)
        {
            throw new IOException(
                "The snapshot contains the type " + type + " instead of the expected type "
                    + expectedType + ".");
        }
    }

    /// <summary>Creates a new instance of the class with the given name.</summary>
    /// <param name="className">The name of the class with its assembly, such as
    /// <c>Example.Listener, Example</c>.</param>
    /// <typeparam name="T">The type that the class must have.</typeparam>
    /// <exception cref="FlinkException">If the class could not be found.</exception>
    /// <exception cref="InvalidCastException">If the class does not have the type.</exception>
    /// <exception cref="InvalidOperationException">If the class could not be instantiated. The exception
    /// contains a detailed message about the reason why the instantiation failed.</exception>
    public static T Instantiate<T>(string className)
    {
        Type type;
        try
        {
            type = ResolveTypeByName(className);
        }
        catch (IOException e)
        {
            throw new FlinkException(
                $"Could not instantiate class '{className}' of type '{typeof(T)}'. Please make sure that the "
                    + "name includes the assembly, such as 'Example.Listener, Example', and that the "
                    + "assembly can be loaded.",
                e);
        }

        if (!type.IsAssignableTo(typeof(T)))
        {
            throw new InvalidCastException(
                $"The class '{type}' is not a subclass of '{typeof(T)}' as is required.");
        }

        try
        {
            return (T)Activator.CreateInstance(type)!;
        }
        catch (TargetInvocationException e)
        {
            throw new InvalidOperationException(
                $"Could not instantiate type '{type}'. Most likely the constructor (or a member variable "
                    + $"initialization) threw an exception: {e.InnerException!.Message}",
                e.InnerException);
        }
        catch (Exception e) when (e is MissingMethodException or ArgumentException)
        {
            // the class is abstract or generic, or it has no public constructor without arguments
            throw new InvalidOperationException($"The class '{type}' is not instantiable: {e.Message}", e);
        }
    }

    /// <summary>
    /// Copies the given object together with everything that it refers to. Fields with
    /// <see cref="NonSerializedAttribute"/> have their default value in the copy.
    ///
    /// <para>PORT NOTE: Java serializes and deserializes the object. Since .NET can't serialize lambdas, the
    /// port copies it in memory instead. What can't be copied, such as an open file or a connection, is
    /// reported with the field that holds it.</para>
    /// </summary>
    /// <typeparam name="T">Type of the object to copy.</typeparam>
    /// <param name="obj">Object to copy.</param>
    /// <returns>The copy, or null if the object is null.</returns>
    /// <exception cref="InvalidProgramException">If the object, or an object that it refers to, can't be
    /// copied.</exception>
    [return: NotNullIfNotNull(nameof(obj))]
    public static T Clone<T>(T obj) => obj is null ? obj : (T)ObjectCopier.Copy(obj);

    /// <summary>
    /// Whether the exception is one of those that <see cref="Type.GetType(string, bool)"/> throws
    /// for a name that it cannot resolve (Java: <c>ClassNotFoundException</c>).
    /// </summary>
    internal static bool IsTypeNotFound(Exception e) =>
        e is TypeLoadException or FileNotFoundException or FileLoadException
            or BadImageFormatException or ArgumentException;

    private static string QualifiedName(Type type)
    {
        if (type.IsArray)
        {
            string rank = type.IsSZArray ? "[]" : "[" + new string(',', type.GetArrayRank() - 1) + "]";
            return QualifiedName(type.GetElementType()!) + rank;
        }

        if (type.IsGenericType && !type.IsGenericTypeDefinition)
        {
            IEnumerable<string> arguments =
                type.GetGenericArguments().Select(a => "[" + GetPortableTypeName(a) + "]");
            return type.GetGenericTypeDefinition().FullName + "[" + string.Join(",", arguments) + "]";
        }

        return type.FullName
            ?? throw new ArgumentException("Type " + type + " has no persistable name.");
    }
}
