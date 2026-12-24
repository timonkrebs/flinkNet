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

namespace FlinkNet.Api.Common.Functions.Util;

/// <summary>Utility class that contains helper methods to work with Flink <see cref="IFunction"/>
/// class.</summary>
[Internal]
public static class FunctionUtils
{
    public static void OpenFunction(IFunction function, IOpenContext openContext)
    {
        if (function is IRichFunction richFunction)
        {
            richFunction.Open(openContext);
        }
    }

    public static void CloseFunction(IFunction function)
    {
        if (function is IRichFunction richFunction)
        {
            richFunction.Close();
        }
    }

    public static void SetFunctionRuntimeContext(IFunction function, IRuntimeContext context)
    {
        if (function is IRichFunction richFunction)
        {
            richFunction.RuntimeContext = context;
        }
    }

    public static IRuntimeContext GetFunctionRuntimeContext(
        IFunction function, IRuntimeContext defaultContext) =>
        function is IRichFunction richFunction ? richFunction.RuntimeContext : defaultContext;

    /// <summary>Returns the function of a reducing state, unless it is a rich function.</summary>
    internal static IReduceFunction<T> CheckNotRich<T>(IReduceFunction<T> reduceFunction)
    {
        ArgumentNullException.ThrowIfNull(reduceFunction);
        if (reduceFunction is IRichFunction)
        {
            throw new NotSupportedException("ReduceFunction of ReducingState can not be a RichFunction.");
        }
        return reduceFunction;
    }
}
