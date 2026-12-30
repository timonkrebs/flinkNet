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

namespace FlinkNet.Runtime.State;

/// <summary>
/// A dedicated output stream that produces a <see cref="IStreamStateHandle"/> when closed.
///
/// <para><b>Important:</b> When closing this stream after the successful case, you must call
/// <see cref="CloseAndGetHandle"/> - only that method will actually retain the resource written to. The
/// method has the semantics of "close on success". The <see cref="Stream.Dispose()"/> method is supposed to
/// remove the target resource if called before <see cref="CloseAndGetHandle"/>, hence having the semantics of
/// "close on failure". That way, simple <c>using</c> statements automatically clean up unsuccessful partial
/// state resources in case the writing does not complete.</para>
///
/// <para>Another thread can dispose this stream to stop the one that writes to it.</para>
/// </summary>
[Internal]
public abstract class CheckpointStateOutputStream : WriteOnlyStream
{
    /// <summary>
    /// Closes the stream and gets a state handle that can create an input stream producing the data written
    /// to this stream.
    ///
    /// <para>This closing must be called (also when the caller is not interested in the handle) to
    /// successfully close the stream and retain the produced resource. In contrast, the
    /// <see cref="Stream.Dispose()"/> method removes the target resource when called.</para>
    /// </summary>
    /// <returns>A state handle that can create an input stream producing the data written to this stream, or
    /// null if nothing was written.</returns>
    /// <exception cref="IOException">Thrown, if the stream cannot be closed.</exception>
    public abstract IStreamStateHandle? CloseAndGetHandle();
}
