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

namespace FlinkNet.Runtime.State.Ttl;

/// <summary>
/// This class wraps user value of state with TTL. Visibility is public for usage with external tools.
///
/// <para>PORT NOTE: a class in Java. As a struct, state with a timestamp needs no additional object.</para>
/// </summary>
/// <param name="UserValue">The value of the user.</param>
/// <param name="LastAccessTimestamp">When it was last written, or read if this renews it.</param>
/// <typeparam name="T">Type of the user value of state with TTL</typeparam>
public readonly record struct TtlValue<T>(T UserValue, long LastAccessTimestamp);
