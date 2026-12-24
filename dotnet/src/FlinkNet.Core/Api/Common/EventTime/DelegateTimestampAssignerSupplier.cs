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

namespace FlinkNet.Api.Common.EventTime;

/// <summary>
/// An <see cref="ITimestampAssignerSupplier{T}"/> that calls a delegate.
///
/// <para>PORT NOTE: in Java, a lambda expression can be a <c>TimestampAssignerSupplier</c>. In C#, it can
/// only be a delegate.</para>
/// </summary>
internal sealed class DelegateTimestampAssignerSupplier<T> : ITimestampAssignerSupplier<T>
{
    private readonly Func<TimestampAssignerSupplier.IContext, ITimestampAssigner<T>> _createAssigner;

    public DelegateTimestampAssignerSupplier(
        Func<TimestampAssignerSupplier.IContext, ITimestampAssigner<T>> timestampAssigner)
    {
        ArgumentNullException.ThrowIfNull(timestampAssigner);
        _createAssigner = timestampAssigner;
    }

    public ITimestampAssigner<T> CreateTimestampAssigner(TimestampAssignerSupplier.IContext context) =>
        _createAssigner(context);
}
