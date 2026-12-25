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
using FlinkNet.Util;

namespace FlinkNet.Core.Fs;

/// <summary>
/// This class allows to register instances of <see cref="IDisposable"/>, which are all closed if this
/// registry is closed.
///
/// <para>Registering to an already closed registry will throw an exception and close the provided
/// object.</para>
///
/// <para>Unlike <see cref="CloseableRegistry"/> this class can throw an exception during the close, see
/// <see cref="IOUtils.CloseAll"/>.</para>
///
/// <para>This class closes all registered objects in the reverse registration order.</para>
/// </summary>
[Internal]
public class AutoCloseableRegistry : AbstractAutoCloseableRegistry<IDisposable>
{
    private readonly bool _reverse;

    /// <param name="reverse">whether the registered objects should be closed in the reversed order of the
    /// registration (true), or in the order of the registration (false).</param>
    public AutoCloseableRegistry(bool reverse = true)
        : base(EqualityComparer<IDisposable>.Default) => _reverse = reverse;

    /// <summary>This implementation implies that any exception is possible during closing.</summary>
    protected override void DoClose(IReadOnlyList<IDisposable> toClose) =>
        IOUtils.CloseAll(_reverse ? toClose.Reverse() : toClose);
}
