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

using FlinkNet.Util;
using Xunit;

namespace FlinkNet.Tests.Util;

/// <summary>Tests for <see cref="FatalExitExceptionHandler"/>. They can't let it end the process. Not in
/// Java.</summary>
public class FatalExitExceptionHandlerTest
{
    /// <summary>.NET does not print an exception of this type.</summary>
    [Fact]
    public void TestInterruptionBecomesVisible()
    {
        var interruption = new ThreadInterruptedException();

        Exception exception = FatalExitExceptionHandler.MakeVisible(interruption);

        Assert.IsNotType<ThreadInterruptedException>(exception);
        Assert.Same(interruption, exception.InnerException);
    }

    [Fact]
    public void TestOtherExceptionsAreVisible()
    {
        Exception[] exceptions =
            [new IOException(), new OperationCanceledException(), new DerivedInterruptedException()];

        Assert.All(
            exceptions,
            exception => Assert.Same(exception, FatalExitExceptionHandler.MakeVisible(exception)));
    }

    private sealed class DerivedInterruptedException : ThreadInterruptedException;
}
