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
using FlinkNet.Api.Common.Functions.Util;
using Xunit;

namespace FlinkNet.Tests.Api.Common.Functions;

/// <summary>Tests for <see cref="WrappingFunction{T}"/> and <see cref="FunctionUtils"/>.</summary>
public class WrappingFunctionTest
{
    [Fact]
    public void TestWrapRichFunction()
    {
        var wrapped = new RecordingFunction();
        var wrapper = new Wrapper(wrapped);
        var context = new TestRuntimeContext();

        Assert.Same(wrapped, wrapper.WrappedFunction);
        wrapper.RuntimeContext = context;
        Assert.Same(context, wrapper.RuntimeContext);
        Assert.Same(context, wrapped.RuntimeContext);

        wrapper.Open(DefaultOpenContext.Instance);
        Assert.Same(DefaultOpenContext.Instance, Assert.Single(wrapped.Calls));
        wrapper.Close();
        Assert.Equal([DefaultOpenContext.Instance, "closed"], wrapped.Calls);
    }

    [Fact]
    public void TestWrapPlainFunction()
    {
        var context = new TestRuntimeContext();

        foreach (IFunction function in new IFunction[] { new PlainFunction(), null! })
        {
            var wrapper = new Wrapper(function) { RuntimeContext = context };
            wrapper.Open(DefaultOpenContext.Instance);
            wrapper.Close();

            Assert.Same(context, wrapper.RuntimeContext);
        }
    }

    [Fact]
    public void TestGetFunctionRuntimeContext()
    {
        var context = new TestRuntimeContext();
        var defaultContext = new TestRuntimeContext();

        Assert.Same(
            context,
            FunctionUtils.GetFunctionRuntimeContext(
                new RecordingFunction { RuntimeContext = context }, defaultContext));
        Assert.Same(
            defaultContext, FunctionUtils.GetFunctionRuntimeContext(new PlainFunction(), defaultContext));
    }

    private sealed class Wrapper(IFunction function) : WrappingFunction<IFunction>(function);

    private sealed class PlainFunction : IFunction;

    private sealed class RecordingFunction : AbstractRichFunction
    {
        public List<object> Calls { get; } = [];

        public override void Open(IOpenContext openContext) => Calls.Add(openContext);

        public override void Close() => Calls.Add("closed");
    }
}
