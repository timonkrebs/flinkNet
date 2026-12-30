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

using System.Diagnostics;
using System.Reflection;
using System.Runtime.ExceptionServices;

namespace FlinkNet.Runtime.Rpc.Local;

/// <summary>
/// The place where a call comes from. If the call times out, its exception is created by another thread, and
/// would otherwise only show the place where someone waits for the answer.
/// </summary>
internal sealed class CallStack
{
    private readonly StackTrace _stackTrace = new(skipFrames: 1, fNeedFileInfo: false);

    /// <summary>Adds the methods that have led to the call to the stack trace of an exception.</summary>
    /// <param name="exception">an exception that has not been thrown yet</param>
    public void AddTo(Exception exception)
    {
        // The first methods are those of the proxy, which don't help anyone
        IEnumerable<StackFrame> caller =
            _stackTrace.GetFrames().SkipWhile(frame => IsInternal(frame.GetMethod()));
        ExceptionDispatchInfo.SetRemoteStackTrace(exception, new StackTrace(caller).ToString().TrimEnd());
    }

    private static bool IsInternal(MethodBase? method) =>
        method?.DeclaringType is { } type
        && (type.Assembly == typeof(CallStack).Assembly || type.BaseType == typeof(RpcGatewayProxy));
}
