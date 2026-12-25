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
using FlinkNet.Api.Common.Serialization;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Types;

namespace FlinkNet.Api.TypeUtils;

/// <summary>A <see cref="TypeInformation{T}"/> for the <see cref="Either{TLeft, TRight}"/>
/// type.</summary>
/// <typeparam name="TLeft">the Left value type</typeparam>
/// <typeparam name="TRight">the Right value type</typeparam>
[Public]
public class EitherTypeInfo<TLeft, TRight> : TypeInformation<Either<TLeft, TRight>>
{
    [PublicEvolving]
    public EitherTypeInfo(TypeInformation<TLeft> leftType, TypeInformation<TRight> rightType)
    {
        ArgumentNullException.ThrowIfNull(leftType);
        ArgumentNullException.ThrowIfNull(rightType);
        LeftType = leftType;
        RightType = rightType;
    }

    [PublicEvolving]
    public override bool IsBasicType => false;

    [PublicEvolving]
    public override bool IsTupleType => false;

    [PublicEvolving]
    public override int Arity => 1;

    [PublicEvolving]
    public override int TotalFields => 1;

    [PublicEvolving]
    public override Type TypeClass => typeof(Either<TLeft, TRight>);

    [PublicEvolving]
    public override IReadOnlyDictionary<string, TypeInformation?> GetGenericParameters() =>
        new Dictionary<string, TypeInformation?>
        {
            [nameof(TLeft)] = LeftType,
            [nameof(TRight)] = RightType,
        };

    [PublicEvolving]
    public override bool IsKeyType => false;

    [PublicEvolving]
    public override TypeSerializer<Either<TLeft, TRight>> CreateSerializer(ISerializerConfig config) =>
        new EitherSerializer<TLeft, TRight>(
            LeftType.CreateSerializer(config), RightType.CreateSerializer(config));

    public override string ToString() => "Either <" + LeftType + ", " + RightType + ">";

    public override bool Equals(object? obj) =>
        obj is EitherTypeInfo<TLeft, TRight> other
            && other.CanEqual(this)
            && LeftType.Equals(other.LeftType)
            && RightType.Equals(other.RightType);

    public override int GetHashCode() => 17 * LeftType.GetHashCode() + RightType.GetHashCode();

    public override bool CanEqual(object obj) => obj is EitherTypeInfo<TLeft, TRight>;

    // --------------------------------------------------------------------------------------------

    public TypeInformation<TLeft> LeftType { get; }

    public TypeInformation<TRight> RightType { get; }
}
