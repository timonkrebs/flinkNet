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

namespace FlinkNet.Runtime.Concurrent;

/// <summary>A future whose result is calculated by the thread that calls <see cref="Run"/>. This is Java's
/// interface with the same name.</summary>
/// <typeparam name="T">The type of the result.</typeparam>
public interface IRunnableFuture<T>
{
    /// <summary>The result, which is complete at the end of <see cref="Run"/>, or after
    /// <see cref="Cancel"/>.</summary>
    Task<T> Task { get; }

    /// <summary>Calculates the result, unless this has been started before, or was cancelled.</summary>
    void Run();

    /// <summary>
    /// Cancels the future, also if its result is being calculated.
    ///
    /// <para>PORT NOTE: does not interrupt the thread that calculates the result, unlike Java's
    /// <c>cancel(true)</c>. In .NET, an interruption stays pending until the thread waits for something, and
    /// could affect what the thread does next.</para>
    /// </summary>
    /// <returns>whether the future is cancelled now. It is not if its result was already complete.</returns>
    bool Cancel();
}
