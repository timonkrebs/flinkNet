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
using FlinkNet.Streaming.Runtime.StreamRecords;

namespace FlinkNet.Streaming.Api.Operators;

/// <summary>Interface for stream operators with one input. Use <see cref="AbstractStreamOperator{TOut}"/> as
/// a base class if you want to implement a custom operator.</summary>
/// <typeparam name="TIn">The input type of the operator</typeparam>
/// <typeparam name="TOut">The output type of the operator</typeparam>
[PublicEvolving]
public interface IOneInputStreamOperator<TIn, TOut> : IStreamOperator<TOut>, IInput<TIn>
{
    void IInput<TIn>.SetKeyContextElement(StreamRecord<TIn> record) => SetKeyContextElement1(record);
}
