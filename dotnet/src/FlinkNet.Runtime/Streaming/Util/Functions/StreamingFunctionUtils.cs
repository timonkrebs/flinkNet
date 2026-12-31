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
using FlinkNet.Api.Common;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Checkpoint;
using FlinkNet.Streaming.Api.Operators;

namespace FlinkNet.Streaming.Util.Functions;

/// <summary>
/// Utility class that contains helper methods to work with Flink Streaming <see cref="IFunction"/>s. This is
/// similar to <see cref="FlinkNet.Api.Common.Functions.Util.FunctionUtils"/> but has additional methods for
/// invoking interfaces that only exist in the streaming API.
/// </summary>
[Internal]
public static class StreamingFunctionUtils
{
    /// <summary>Passes the output type to the function, if it is an
    /// <see cref="IOutputTypeConfigurable{TOut}"/> or if it wraps one.</summary>
    public static void SetOutputType<T>(
        IFunction userFunction, TypeInformation<T> outTypeInfo, ExecutionConfig executionConfig)
    {
        ArgumentNullException.ThrowIfNull(outTypeInfo);
        ArgumentNullException.ThrowIfNull(executionConfig);

        Unwrap<IOutputTypeConfigurable<T>>(userFunction)?.SetOutputType(outTypeInfo, executionConfig);
    }

    /// <summary>Lets the function write its state, if it is an <see cref="ICheckpointedFunction"/> or if it
    /// wraps one.</summary>
    public static void SnapshotFunctionState(IStateSnapshotContext context, IFunction userFunction)
    {
        ArgumentNullException.ThrowIfNull(context);

        Unwrap<ICheckpointedFunction>(userFunction)?.SnapshotState(context);
    }

    /// <summary>Lets the function create or restore its state, if it is an
    /// <see cref="ICheckpointedFunction"/> or if it wraps one.</summary>
    public static void RestoreFunctionState(IStateInitializationContext context, IFunction userFunction)
    {
        ArgumentNullException.ThrowIfNull(context);

        Unwrap<ICheckpointedFunction>(userFunction)?.InitializeState(context);
    }

    /// <summary>Returns the first function with the given type, starting with the outermost one, or null if
    /// there is none.</summary>
    private static T? Unwrap<T>(IFunction userFunction)
        where T : class
    {
        IFunction function = userFunction;
        while (true)
        {
            if (function is T result)
            {
                return result;
            }

            // inspect if the user function is wrapped, then unwrap and try again with the inner function
            if (function is not WrappingFunction wrapper)
            {
                return null;
            }

            function = wrapper.UntypedWrappedFunction;
        }
    }
}
