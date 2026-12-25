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

using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Common.TypeUtils.Base;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Tests.Api.Common.TypeUtils;
using FlinkNet.Types;

namespace FlinkNet.Tests.Api.TypeUtils.Runtime;

/// <summary>A test for the <see cref="EitherSerializer{TLeft, TRight}"/>.</summary>
public class EitherSerializerCommonTest : SerializerTestBase<Either<string, int>>
{
    protected override TypeSerializer<Either<string, int>> CreateSerializer() =>
        new EitherSerializer<string, int>(StringSerializer.Instance, IntSerializer.Instance);

    protected override int ExpectedLength => -1;

    protected override Either<string, int>[] GetTestData() =>
    [
        new Either<string, int>.Left("hello friend"),
        new Either<string, int>.Left("hello friend"),
        new Either<string, int>.Right(37),
        new Either<string, int>.Left("hello friend"),
        new Either<string, int>.Right(1569653),
        new Either<string, int>.Left("hello friend"),
    ];
}
