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
using System.Reflection.Emit;
using System.Text.RegularExpressions;
using FlinkNet.Util.Concurrent;
using Microsoft.Extensions.Logging;
using Xunit;
using Xunit.Abstractions;

namespace FlinkNet.Tests;

/// <summary>
/// Checks the compiled code of all projects for mistakes that the compiler doesn't find. Not in Java.
///
/// <para>Each log message must have as many arguments as placeholders. The compiler itself only checks this
/// for the methods of the logging library, and not for those of <see cref="FlinkLoggerExtensions"/>. And
/// locks must be taken with <see cref="Synchronized"/>, since an interruption would break the <c>lock</c>
/// statement.</para>
/// </summary>
public class CompiledCodeTest(ITestOutputHelper output)
{
    private static readonly Dictionary<short, OpCode> OpCodesByValue = typeof(OpCodes)
        .GetFields(BindingFlags.Public | BindingFlags.Static)
        .Select(field => (OpCode)field.GetValue(null)!)
        .ToDictionary(code => code.Value);

    private readonly List<string> _problems = [];
    private int _messages;
    private int _locks;

    [Fact]
    public void TestAllProjects()
    {
        string[] files = [.. Directory.GetFiles(AppContext.BaseDirectory, "FlinkNet.*.dll")
            .Where(file => !file.EndsWith(".Tests.dll", StringComparison.Ordinal))];

        foreach (string file in files)
        {
            Check(Assembly.Load(AssemblyName.GetAssemblyName(file)));
        }

        output.WriteLine($"{files.Length} projects, {_messages} messages, {_locks} locks");
        Assert.Empty(_problems);
        Assert.InRange(files.Length, 6, 100);
        Assert.InRange(_messages, 200, 10_000);
        Assert.InRange(_locks, 200, 10_000);
    }

    [Theory]
    [InlineData(nameof(Examples.Good), null)]
    [InlineData(nameof(Examples.TooFewArguments), "'{One} {Two}' has 1 arguments")]
    [InlineData(nameof(Examples.TooManyArguments), "'nothing' has 1 arguments")]
    [InlineData(nameof(Examples.NoConstant), "the message is not constant")]
    [InlineData(nameof(Examples.LoggingLibrary), "calls LoggerExtensions.LogDebug")]
    [InlineData(nameof(Examples.Lock), "calls Monitor.Enter")]
    public void TestProblemsAreFound(string method, string? problem)
    {
        Check(typeof(Examples).GetMethod(method)!, []);

        Assert.Equal(problem is null ? [] : [$"{typeof(Examples)}.{method}: {problem}"], _problems);
    }

    private void Check(Assembly assembly)
    {
        const BindingFlags All = BindingFlags.Public | BindingFlags.NonPublic | BindingFlags.Static
            | BindingFlags.Instance | BindingFlags.DeclaredOnly;
        var calledMethods = new Dictionary<int, MethodBase?>();
        foreach (Type type in assembly.GetTypes())
        {
            if (type != typeof(FlinkLoggerExtensions) && type != typeof(Synchronized))
            {
                MethodBase[] methods = [.. type.GetMethods(All), .. type.GetConstructors(All)];
                Array.ForEach(methods, method => Check(method, calledMethods));
            }
        }
    }

    private void Check(MethodBase method, Dictionary<int, MethodBase?> calledMethods)
    {
        // the constant strings that are followed by an array of objects, which no method has got yet
        var formats = new Stack<(string Message, int NumArguments)>();
        string? message = null;
        int number = 0;
        foreach ((OpCode code, int operand) in ReadCode(method))
        {
            if (code == OpCodes.Ldstr)
            {
                message = method.Module.ResolveString(operand);
                continue;
            }
            if (code.Name!.StartsWith("ldc.i4", StringComparison.Ordinal))
            {
                number = GetNumber(code, operand);
                continue;
            }

            if (code == OpCodes.Newarr)
            {
                if (message is not null && method.Module.ResolveType(operand) == typeof(object))
                {
                    formats.Push((message, number));
                }
            }
            else if ((code == OpCodes.Call || code == OpCodes.Callvirt)
                && ResolveMethod(method, operand, calledMethods) is { } called)
            {
                if (called.DeclaringType == typeof(Array) && called.Name == nameof(Array.Empty))
                {
                    if (message is not null)
                    {
                        formats.Push((message, 0));
                    }
                }
                else if (called.DeclaringType == typeof(LoggerExtensions)
                    || (called.DeclaringType == typeof(Monitor) && called.Name == nameof(Monitor.Enter)))
                {
                    AddProblem(method, $"calls {called.DeclaringType.Name}.{called.Name}");
                }
                else if (called.DeclaringType == typeof(Synchronized))
                {
                    _locks++;
                }
                else if (HasFormat(called))
                {
                    bool isConstant = formats.TryPop(out (string Message, int NumArguments) format);
                    if (called.DeclaringType == typeof(FlinkLoggerExtensions))
                    {
                        _messages++;
                        if (!isConstant)
                        {
                            AddProblem(method, "the message is not constant");
                        }
                        else if (CountPlaceholders(format.Message) != format.NumArguments)
                        {
                            AddProblem(method, $"'{format.Message}' has {format.NumArguments} arguments");
                        }
                    }
                }
            }
            message = null;
        }
    }

    private void AddProblem(MethodBase method, string problem) =>
        _problems.Add($"{method.DeclaringType}.{method.Name}: {problem}");

    private static bool HasFormat(MethodBase method) =>
        method.GetParameters() is [.., { ParameterType: var format }, { ParameterType: var arguments }]
            && format == typeof(string) && arguments == typeof(object[]);

    private static int CountPlaceholders(string message) =>
        Regex.Count(
            message.Replace("{{", "", StringComparison.Ordinal).Replace("}}", "", StringComparison.Ordinal),
            @"\{[^{}]+\}");

    private static MethodBase? ResolveMethod(
        MethodBase caller, int token, Dictionary<int, MethodBase?> calledMethods)
    {
        // generic methods are resolved for each caller, since the token can refer to its type parameters
        bool isGeneric = caller.IsGenericMethod || caller.DeclaringType!.IsGenericType;
        if (isGeneric || !calledMethods.TryGetValue(token, out MethodBase? method))
        {
            method = caller.Module.ResolveMethod(
                token,
                caller.DeclaringType!.IsGenericType ? caller.DeclaringType.GetGenericArguments() : null,
                caller.IsGenericMethod ? caller.GetGenericArguments() : null);
            if (!isGeneric)
            {
                calledMethods.Add(token, method);
            }
        }
        return method;
    }

    private static int GetNumber(OpCode code, int operand) =>
        code == OpCodes.Ldc_I4 || code == OpCodes.Ldc_I4_S
            ? operand
            : code == OpCodes.Ldc_I4_M1 ? -1 : code.Value - OpCodes.Ldc_I4_0.Value;

    /// <summary>Returns the instructions of a method, with their operand if it has at most four
    /// bytes.</summary>
    private static IEnumerable<(OpCode Code, int Operand)> ReadCode(MethodBase method)
    {
        byte[] il = method.GetMethodBody()?.GetILAsByteArray() ?? [];
        for (int i = 0; i < il.Length;)
        {
            OpCode code = OpCodesByValue[il[i] == 0xFE ? (short)(0xFE00 | il[i + 1]) : il[i]];
            i += code.Size;
            int size = code.OperandType switch
            {
                OperandType.InlineNone => 0,
                OperandType.ShortInlineBrTarget => 1,
                OperandType.ShortInlineI => 1,
                OperandType.ShortInlineVar => 1,
                OperandType.InlineVar => 2,
                OperandType.InlineI8 => 8,
                OperandType.InlineR => 8,
                OperandType.InlineSwitch => 4 + (4 * BitConverter.ToInt32(il, i)),
                _ => 4,
            };
            yield return (code, size == 4 ? BitConverter.ToInt32(il, i) : size == 1 ? (sbyte)il[i] : 0);
            i += size;
        }
    }

    private static class Examples
    {
        public static void Good(ILogger logger, Exception exception, string[] values)
        {
            logger.LogDebug("nothing");
            logger.LogDebug(exception, "{{nothing}}");
            logger.LogWarning("{One} {Two}", values.Length == 0 ? "none" : values[0], "constant");
            logger.LogError(
                exception, "{One}", string.Format(null, "{0} {1} {2} {3}", values[0], 2, 3, values[1]));
            logger.LogTrace("{1}{2}{3}{4}{5}{6}{7}{8}{9}{10}", 1, 2, 3, 4, 5, 6, 7, 8, 9, 10);
            using (Synchronized.On(values))
            {
                Monitor.Pulse(values);
            }
        }

        public static void TooFewArguments(ILogger logger) => logger.LogDebug("{One} {Two}", 1);

        public static void TooManyArguments(ILogger logger, Exception exception) =>
            logger.LogInformation(exception, "nothing", "something");

        public static void NoConstant(ILogger logger, string message) => logger.LogDebug(message);

        public static void LoggingLibrary(ILogger logger) =>
            LoggerExtensions.LogDebug(logger, "{One}", "something");

        public static void Lock(object lockObject)
        {
            lock (lockObject)
            {
                Monitor.Pulse(lockObject);
            }
        }
    }
}
