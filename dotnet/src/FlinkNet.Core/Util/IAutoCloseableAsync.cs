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

namespace FlinkNet.Util;

/// <summary>
/// Interface which allows to close a resource in a non blocking fashion.
///
/// <para>PORT NOTE: Java also has a method that blocks until the resource is closed, so that it works with
/// <c>try</c>. In C#, <c>await using</c> closes such a resource without blocking.</para>
/// </summary>
public interface IAutoCloseableAsync : IAsyncDisposable
{
    /// <summary>
    /// Trigger the closing of the resource and return the corresponding close task.
    /// </summary>
    /// <returns>Task which is completed once the resource has been closed</returns>
    Task CloseAsync();

    ValueTask IAsyncDisposable.DisposeAsync() => new(CloseAsync());
}
