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

using FlinkNet.Util;

namespace FlinkNet.Runtime.State;

/// <summary>
/// A reference to a storage location. This is a wrapper around an array of bytes that are subject to
/// interpretation by the state backend's storage locations (similar as a serializer needs to interpret byte
/// streams). There is special handling for a 'default location', which can be used as an optimization by
/// state backends, when no extra information is needed to determine where the checkpoints should be stored
/// (all information can be derived from the configuration and the checkpoint id).
///
/// <para><b>Why is this simply a byte array?</b> The reference is represented via raw bytes, which are
/// subject to interpretation by the state backends. We did not add any more typing and serialization
/// abstraction in between, because these types need to serialize/deserialize fast in between network streams
/// (byte buffers) and barriers. We may ultimately add some more typing if we simply keep the byte buffers for
/// the checkpoint barriers and forward them, thus saving decoding and re-encoding these references
/// repeatedly.</para>
/// </summary>
public sealed class CheckpointStorageLocationReference
{
    /// <summary>The singleton object for the default reference.</summary>
    public static readonly CheckpointStorageLocationReference Default = new();

    /// <summary>The encoded location reference. null indicates the default location.</summary>
    private readonly byte[]? _encodedReference;

    /// <summary>Creates a new location reference.</summary>
    /// <param name="encodedReference">The location reference, represented as bytes (non null)</param>
    public CheckpointStorageLocationReference(byte[] encodedReference)
    {
        ArgumentNullException.ThrowIfNull(encodedReference);
        if (encodedReference.Length == 0)
        {
            throw new ArgumentException("The reference must not be empty.");
        }
        _encodedReference = encodedReference;
    }

    /// <summary>Private constructor for singleton only.</summary>
    private CheckpointStorageLocationReference()
    {
    }

    /// <summary>
    /// Gets the reference bytes. The default reference has none.
    ///
    /// <para><b>Important:</b> For efficiency, this property does not make a defensive copy, so the caller
    /// must not modify the bytes in the array.</para>
    /// </summary>
    public byte[] ReferenceBytes => _encodedReference ?? [];

    /// <summary>Returns true, if this object is the default reference.</summary>
    public bool IsDefaultReference => _encodedReference is null;

    public override bool Equals(object? obj) =>
        obj is CheckpointStorageLocationReference that
            && IsDefaultReference == that.IsDefaultReference
            && ReferenceBytes.AsSpan().SequenceEqual(that.ReferenceBytes);

    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.AddBytes(ReferenceBytes);
        return hash.ToHashCode();
    }

    public override string ToString() =>
        _encodedReference is null ? "(default)" : StringUtils.ByteToHexString(_encodedReference);
}
