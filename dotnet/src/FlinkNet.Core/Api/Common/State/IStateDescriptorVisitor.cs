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

namespace FlinkNet.Api.Common.State;

/// <summary>Does something that depends on the kind of state, see
/// <see cref="StateDescriptor.Accept{TResult}"/>.</summary>
/// <typeparam name="TResult">The type of the result.</typeparam>
internal interface IStateDescriptorVisitor<out TResult>
{
    TResult VisitValue<T>(ValueStateDescriptor<T> descriptor);

    TResult VisitList<T>(ListStateDescriptor<T> descriptor);

    TResult VisitMap<TKey, TValue>(MapStateDescriptor<TKey, TValue> descriptor)
        where TKey : notnull;

    TResult VisitReducing<T>(ReducingStateDescriptor<T> descriptor);

    TResult VisitAggregating<TIn, TAcc, TOut>(AggregatingStateDescriptor<TIn, TAcc, TOut> descriptor);

    /// <summary>For a descriptor that is not one of Flink's own.</summary>
    TResult VisitOther(StateDescriptor descriptor);
}
