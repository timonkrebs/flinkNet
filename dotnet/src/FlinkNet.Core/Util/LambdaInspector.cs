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

using System.Buffers.Binary;
using System.Reflection;
using System.Reflection.Emit;
using System.Runtime.CompilerServices;

namespace FlinkNet.Util;

/// <summary>
/// Finds out which variables a lambda uses, and what they are called in the source code.
///
/// <para>The C# compiler turns the variables of a scope that are used by any of its lambdas into the fields
/// of one object, the closure. The lambdas become methods of its class. A lambda in an inner scope has its
/// own closure, which refers to the one of the outer scope.</para>
///
/// <para>PORT NOTE: Java's <c>ClosureCleaner</c> analyzes the byte code for the same reason, but only for
/// references from an inner class to its enclosing object.</para>
/// </summary>
internal static class LambdaInspector
{
    private const string ClosurePrefix = "<>c__DisplayClass";
    private const string OuterClosurePrefix = "CS$<>8__locals";

    private static readonly OpCode[] OneByteOpCodes = new OpCode[256];
    private static readonly OpCode[] TwoByteOpCodes = new OpCode[256];

    static LambdaInspector()
    {
        foreach (FieldInfo field in typeof(OpCodes).GetFields(BindingFlags.Public | BindingFlags.Static))
        {
            var opCode = (OpCode)field.GetValue(null)!;
            (opCode.Size == 1 ? OneByteOpCodes : TwoByteOpCodes)[opCode.Value & 0xFF] = opCode;
        }
    }

    /// <summary>Whether the objects of a type hold the variables of lambdas.</summary>
    public static bool IsClosure(Type type) =>
        type.Name.StartsWith(ClosurePrefix, StringComparison.Ordinal)
            && type.IsDefined(typeof(CompilerGeneratedAttribute));

    /// <summary>Whether a method is a lambda or a local function.</summary>
    public static bool IsLambda(MethodInfo method) => IsGenerated(method);

    /// <summary>
    /// Returns those variables that a lambda uses. This includes the use by lambdas and local functions
    /// inside of the lambda, and by what the compiler generates for <c>async</c> and <c>yield</c>. If the
    /// code can't be analyzed, all variables are returned.
    /// </summary>
    /// <param name="variables">The fields of the closure.</param>
    /// <param name="lambda">The method of the lambda, or null if something else uses the closure.</param>
    public static IEnumerable<FieldInfo> GetUsedVariables(FieldInfo[] variables, MethodInfo? lambda)
    {
        if (lambda is null || variables.Length == 0 || FindReferencedFields(lambda) is not { } used)
        {
            return variables;
        }

        return variables.Where(variable => used.Contains((variable.Module, variable.MetadataToken)));
    }

    /// <summary>Finds all fields in the code of a lambda. The result is null if a part of the code can't be
    /// analyzed.</summary>
    private static HashSet<(Module Module, int Token)>? FindReferencedFields(MethodInfo lambda)
    {
        var fields = new HashSet<(Module Module, int Token)>();
        var visited = new HashSet<(Module Module, int Token)>();
        var methods = new Stack<MethodBase>([lambda]);
        try
        {
            while (methods.TryPop(out MethodBase? method))
            {
                if (!visited.Add((method.Module, method.MetadataToken)) || !IsWrittenInCSharp(method))
                {
                    continue;
                }

                if (method.GetMethodBody()?.GetILAsByteArray() is not { } code)
                {
                    return null;
                }

                foreach (MemberInfo member in GetReferencedMembers(method, code))
                {
                    if (member is FieldInfo)
                    {
                        fields.Add((member.Module, member.MetadataToken));
                    }

                    foreach (MethodBase generated in GetGeneratedMethods(member))
                    {
                        methods.Push(generated);
                    }
                }
            }
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            return null;
        }

        return fields;
    }

    /// <summary>
    /// Returns the methods that the compiler has generated for code inside of the lambda. If the member
    /// belongs to a closure, this is only the method itself, since the other methods belong to other lambdas.
    /// Other generated types, such as those for <c>async</c> and <c>yield</c>, belong to the lambda as a
    /// whole.
    /// </summary>
    private static IEnumerable<MethodBase> GetGeneratedMethods(MemberInfo member)
    {
        var generatedTypes = new HashSet<Type>();
        AddGeneratedType(member as Type ?? member.DeclaringType);
        if (member is MethodInfo { IsGenericMethod: true } genericMethod)
        {
            Array.ForEach(genericMethod.GetGenericArguments(), AddGeneratedType);
        }

        IEnumerable<MethodBase> methods = generatedTypes.SelectMany(
            type => type.GetMembers(
                BindingFlags.Instance | BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic
                    | BindingFlags.DeclaredOnly).OfType<MethodBase>());

        // the code of a local function can be in a method of the class that contains the lambda
        return member is MethodBase method && (IsGenerated(method) || IsGenerated(method.DeclaringType))
            ? methods.Append(method)
            : methods;

        void AddGeneratedType(Type? type)
        {
            if (type is not null && IsGenerated(type) && !IsClosure(type))
            {
                generatedTypes.Add(type);
            }
        }
    }

    /// <summary>Whether a method should have code. Abstract and external methods and those of delegates never
    /// have any.</summary>
    private static bool IsWrittenInCSharp(MethodBase method) =>
        !method.IsAbstract && !method.Attributes.HasFlag(MethodAttributes.PinvokeImpl)
            && (method.MethodImplementationFlags
                & (MethodImplAttributes.CodeTypeMask | MethodImplAttributes.InternalCall)) == 0;

    private static bool IsGenerated(MemberInfo? member) => member?.Name.StartsWith('<') ?? false;

    private static IEnumerable<MemberInfo> GetReferencedMembers(MethodBase method, byte[] code)
    {
        Type[]? typeArguments = method.DeclaringType?.GetGenericArguments();
        Type[]? methodArguments = method.IsGenericMethod ? method.GetGenericArguments() : null;
        int position = 0;
        while (position < code.Length)
        {
            byte first = code[position++];
            OpCode opCode = first == 0xFE ? TwoByteOpCodes[code[position++]] : OneByteOpCodes[first];
            int operand = position + sizeof(int) <= code.Length
                ? BinaryPrimitives.ReadInt32LittleEndian(code.AsSpan(position))
                : 0;
            position += opCode.OperandType switch
            {
                OperandType.InlineNone => 0,
                OperandType.ShortInlineBrTarget or OperandType.ShortInlineI
                    or OperandType.ShortInlineVar => 1,
                OperandType.InlineVar => 2,
                OperandType.InlineI8 or OperandType.InlineR => 8,
                OperandType.InlineSwitch => 4 + (4 * operand),
                _ => 4,
            };
            if (opCode.OperandType is OperandType.InlineField or OperandType.InlineMethod
                or OperandType.InlineTok or OperandType.InlineType)
            {
                yield return method.Module.ResolveMember(operand, typeArguments, methodArguments)!;
            }
        }
    }

    // ------------------------------------------------------------------------
    //  Names in the source code
    // ------------------------------------------------------------------------

    /// <summary>Describes the method of a delegate for an error message, such as
    /// <c>the lambda in Example.Program.Main</c>.</summary>
    public static string Describe(MethodInfo method)
    {
        Type? type = method.DeclaringType;
        while (type is not null && IsGenerated(type))
        {
            type = type.DeclaringType;
        }

        // a lambda is called <Main>b__0, a local function <Main>g__Name|0_1
        int end = method.Name.LastIndexOf('>');
        if (!IsGenerated(method) || end < 0)
        {
            return $"the method {type}.{method.Name}";
        }

        string location = $"{type}.{method.Name[1..end]}";
        string kind = method.Name[(end + 1)..];
        return kind.StartsWith("g__", StringComparison.Ordinal) && kind.Contains('|')
            ? $"the local function {kind[3..kind.IndexOf('|')]} in {location}"
            : $"the lambda in {location}";
    }

    /// <summary>Returns the name of the variable, property or parameter that a field stands for. The result
    /// is empty for a reference to an outer closure.</summary>
    public static string GetSourceName(FieldInfo field)
    {
        string name = field.Name;
        if (name.StartsWith(OuterClosurePrefix, StringComparison.Ordinal))
        {
            return "";
        }

        if (name.StartsWith("<>", StringComparison.Ordinal))
        {
            return name.EndsWith("__this", StringComparison.Ordinal) ? "this" : name;
        }

        // <Name>k__BackingField of a property, <name>P of a parameter of the primary constructor
        return name.StartsWith('<') ? name[1..name.IndexOf('>')] : name;
    }
}
