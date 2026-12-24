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
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using FlinkNet.Api.Functions;

namespace FlinkNet.Api.Common.Operators;

/// <summary>A key that a function computes from a record.</summary>
/// <typeparam name="T">The type of the records.</typeparam>
/// <typeparam name="TKey">The type of the key.</typeparam>
[Internal]
public class SelectorFunctionKeys<T, TKey> : Keys<T>
{
    /// <exception cref="InvalidProgramException">If the type of the key cannot be used as
    /// key.</exception>
    public SelectorFunctionKeys(
        IKeySelector<T, TKey> keyExtractor, TypeInformation<T> inputType, TypeInformation<TKey> keyType)
    {
        ArgumentNullException.ThrowIfNull(keyExtractor);
        ArgumentNullException.ThrowIfNull(inputType);
        ArgumentNullException.ThrowIfNull(keyType);
        if (!keyType.IsKeyType)
        {
            throw new InvalidProgramException(
                $"Return type {keyType} of KeySelector {keyExtractor.GetType()} is not a valid key type");
        }

        KeyExtractor = keyExtractor;
        InputType = inputType;
        KeyType = keyType;

        OriginalKeyTypes.Add(keyType);
        KeyFields.AddRange(
            keyType is ICompositeType compositeType
                ? compositeType.GetFlatFields(ExpressionKeys.SelectAllChar)
                : [new FlatFieldDescriptor(0, keyType)]);
    }

    /// <summary>
    /// Creates a key that a function such as <c>order => order.Customer.Country</c> computes.
    ///
    /// <para>PORT NOTE: in Java, a lambda expression can be a <c>KeySelector</c>. In C#, it can only be a
    /// delegate.</para>
    /// </summary>
    /// <exception cref="InvalidProgramException">If the type of the key cannot be used as
    /// key.</exception>
    public SelectorFunctionKeys(
        Func<T, TKey> keyExtractor, TypeInformation<T> inputType, TypeInformation<TKey> keyType)
        : this(new DelegateKeySelector(keyExtractor), inputType, keyType)
    {
    }

    public TypeInformation<TKey> KeyType { get; }

    public TypeInformation<T> InputType { get; }

    public IKeySelector<T, TKey> KeyExtractor { get; }

    private protected override TypeInformation PartitionKeyType => KeyType;

    public override string ToString() => $"Key function (Type: {KeyType})";

    private sealed class DelegateKeySelector(Func<T, TKey> keyExtractor) : IKeySelector<T, TKey>
    {
        private readonly Func<T, TKey> _keyExtractor =
            keyExtractor ?? throw new ArgumentNullException(nameof(keyExtractor));

        public TKey GetKey(T value) => _keyExtractor(value);
    }
}
