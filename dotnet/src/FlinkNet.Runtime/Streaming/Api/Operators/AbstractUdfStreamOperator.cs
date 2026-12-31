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
using FlinkNet.Api.Common.Functions.Util;
using FlinkNet.Api.Common.State;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Configuration;
using FlinkNet.Runtime.State;
using FlinkNet.Streaming.Api.Graph;
using FlinkNet.Streaming.Runtime.StreamRecords;
using FlinkNet.Streaming.Runtime.Tasks;
using FlinkNet.Streaming.Util.Functions;
using FlinkNet.Util;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>This is used as the base class for operators that have a user-defined function. This class
/// handles the opening and closing of the user-defined functions, as part of the operator life
/// cycle.</summary>
/// <typeparam name="TOut">The output type of the operator</typeparam>
/// <typeparam name="TFunction">The type of the user function</typeparam>
[PublicEvolving]
public abstract class AbstractUdfStreamOperator<TOut, TFunction>
    : AbstractStreamOperator<TOut>, IOutputTypeConfigurable<TOut>, IUserFunctionProvider<TFunction>
    where TFunction : class, IFunction
{
    protected AbstractUdfStreamOperator(TFunction userFunction)
        : this(null, userFunction)
    {
    }

    protected AbstractUdfStreamOperator(StreamOperatorParameters<TOut>? parameters, TFunction userFunction)
        : this(parameters, userFunction, OutputAdjustment.NoAdjustment<TOut>())
    {
    }

    /// <summary>PORT NOTE: Java sets up the operator before it knows the function, which therefore doesn't
    /// get its runtime context if there are parameters.</summary>
    protected AbstractUdfStreamOperator(
        StreamOperatorParameters<TOut>? parameters,
        TFunction userFunction,
        IOutputAdjustment<TOut> outputAdjustment)
        : base(null, outputAdjustment)
    {
        ArgumentNullException.ThrowIfNull(userFunction);
        UserFunction = userFunction;
        if (parameters is not null)
        {
            Setup(parameters);
        }
    }

    /// <summary>The user function executed in this operator.</summary>
    public TFunction UserFunction { get; }

    // ------------------------------------------------------------------------
    //  operator life cycle
    // ------------------------------------------------------------------------

    protected internal override void Setup(
        StreamTask containingTask, StreamConfig config, IOutput<StreamRecord<TOut>> output)
    {
        base.Setup(containingTask, config, output);
        FunctionUtils.SetFunctionRuntimeContext(UserFunction, RuntimeContext);
    }

    public override void SnapshotState(IStateSnapshotContext context)
    {
        base.SnapshotState(context);
        StreamingFunctionUtils.SnapshotFunctionState(context, UserFunction);
    }

    public override void InitializeState(IStateInitializationContext context)
    {
        base.InitializeState(context);
        StreamingFunctionUtils.RestoreFunctionState(context, UserFunction);
    }

    public override void Open()
    {
        base.Open();
        FunctionUtils.OpenFunction(UserFunction, DefaultOpenContext.Instance);
    }

    /// <summary>PORT NOTE: Java doesn't close the function if the state can't be released.</summary>
    /// <inheritdoc/>
    public override void Close() =>
        IOUtils.RunAll([base.Close, () => FunctionUtils.CloseFunction(UserFunction)]);

    // ------------------------------------------------------------------------
    //  checkpointing and recovery
    // ------------------------------------------------------------------------

    public override void NotifyCheckpointComplete(long checkpointId)
    {
        base.NotifyCheckpointComplete(checkpointId);
        (UserFunction as ICheckpointListener)?.NotifyCheckpointComplete(checkpointId);
    }

    public override void NotifyCheckpointAborted(long checkpointId)
    {
        base.NotifyCheckpointAborted(checkpointId);
        (UserFunction as ICheckpointListener)?.NotifyCheckpointAborted(checkpointId);
    }

    // ------------------------------------------------------------------------
    //  Output type configuration
    // ------------------------------------------------------------------------

    public virtual void SetOutputType(TypeInformation<TOut> outTypeInfo, ExecutionConfig executionConfig) =>
        StreamingFunctionUtils.SetOutputType(UserFunction, outTypeInfo, executionConfig);

    // ------------------------------------------------------------------------
    //  Utilities
    // ------------------------------------------------------------------------

    [Internal]
    public override bool UseInterruptibleTimers(IReadableConfig config) =>
        UserFunction is IRichFunction richFunction && richFunction.UseInterruptibleTimers(config);
}
