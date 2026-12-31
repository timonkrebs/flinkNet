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
using FlinkNet.Api.Common.Functions.Util;

namespace FlinkNet.Api.Common.Functions;

/// <summary>
/// Wrapper around <see cref="IFunction"/>.
///
/// <para>PORT NOTE: stands in for Java's <c>WrappingFunction&lt;?&gt;</c>.</para>
/// </summary>
[Internal]
public abstract class WrappingFunction : AbstractRichFunction
{
    private protected WrappingFunction()
    {
    }

    internal abstract IFunction UntypedWrappedFunction { get; }
}

/// <summary>Wrapper around <see cref="IFunction"/>.</summary>
/// <typeparam name="T">The type of the wrapped function.</typeparam>
[Internal]
public abstract class WrappingFunction<T>(T wrappedFunction) : WrappingFunction
    where T : IFunction
{
    public T WrappedFunction { get; } = wrappedFunction;

    internal override IFunction UntypedWrappedFunction => WrappedFunction;

    public override void Open(IOpenContext openContext) =>
        FunctionUtils.OpenFunction(WrappedFunction, openContext);

    public override void Close() => FunctionUtils.CloseFunction(WrappedFunction);

    public override IRuntimeContext RuntimeContext
    {
        get => base.RuntimeContext;
        set
        {
            base.RuntimeContext = value;
            FunctionUtils.SetFunctionRuntimeContext(WrappedFunction, value);
        }
    }
}
