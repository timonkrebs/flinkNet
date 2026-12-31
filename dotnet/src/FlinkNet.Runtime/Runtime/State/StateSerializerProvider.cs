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
using FlinkNet.Api.Common.TypeUtils;

namespace FlinkNet.Runtime.State;

/// <summary>Creates a <see cref="StateSerializerProvider{T}"/>.</summary>
[Internal]
public static class StateSerializerProvider
{
    /// <summary>
    /// Creates a <see cref="StateSerializerProvider{T}"/> for restored state from the previous serializer's
    /// snapshot.
    ///
    /// <para>Once a new serializer is registered for the state, it should be provided via the
    /// <see cref="StateSerializerProvider{T}.RegisterNewSerializerForRestoredState"/> method.</para>
    /// </summary>
    /// <param name="stateSerializerSnapshot">the previous serializer's snapshot.</param>
    /// <typeparam name="T">the type of the state.</typeparam>
    /// <returns>a new <see cref="StateSerializerProvider{T}"/>.</returns>
    public static StateSerializerProvider<T> FromPreviousSerializerSnapshot<T>(
        TypeSerializerSnapshot<T> stateSerializerSnapshot)
    {
        ArgumentNullException.ThrowIfNull(stateSerializerSnapshot);
        return new StateSerializerProvider<T>(null, stateSerializerSnapshot);
    }

    /// <summary>
    /// Creates a <see cref="StateSerializerProvider{T}"/> from the registered state serializer.
    ///
    /// <para>If the state is a restored one, and the previous serializer's snapshot is obtained later on, is
    /// should be supplied via the
    /// <see cref="StateSerializerProvider{T}.SetPreviousSerializerSnapshotForRestoredState"/> method.</para>
    /// </summary>
    /// <param name="registeredStateSerializer">the new state's registered serializer.</param>
    /// <typeparam name="T">the type of the state.</typeparam>
    /// <returns>a new <see cref="StateSerializerProvider{T}"/>.</returns>
    public static StateSerializerProvider<T> FromNewRegisteredSerializer<T>(
        TypeSerializer<T> registeredStateSerializer)
    {
        ArgumentNullException.ThrowIfNull(registeredStateSerializer);
        return new StateSerializerProvider<T>(registeredStateSerializer, null);
    }
}

/// <summary>
/// A <see cref="StateSerializerProvider{T}"/> wraps logic on how to obtain serializers for registered state,
/// either with the previous schema of state in checkpoints or the current schema of state.
///
/// <para>A provider can be created from either a registered state serializer, or the snapshot of the previous
/// state serializer. For the former case, if the state was restored and a snapshot of the previous state
/// serializer was retrieved later on, the snapshot can be set on the provider which also additionally checks
/// the compatibility of the initially registered serializer. Similarly for the latter case, if a new state
/// serializer is registered later on, it can be set on the provider, which then also checks the compatibility
/// of the new registered serializer.</para>
///
/// <para>Simply put, the provider works both directions - either creating it first with a registered
/// serializer or the previous serializer's snapshot, and then setting the previous serializer's snapshot (if
/// the provider was created with a registered serializer) or a new registered state serializer (if the
/// provider was created with a serializer snapshot). Either way, the new registered serializer is checked for
/// schema compatibility once both the new serializer and the previous serializer snapshot is present.</para>
///
/// <para>PORT NOTE: both serializers are for the same type. In .NET, state gets another type if it now
/// expires, for example. See <see cref="RestoredStateConverter"/> for this case.</para>
/// </summary>
/// <typeparam name="T">the type of the state.</typeparam>
[Internal]
public sealed class StateSerializerProvider<T>
{
    /// <summary>
    /// The registered serializer for the state.
    ///
    /// <para>In the case that this provider was created from a restored serializer snapshot, but a new
    /// serializer was never registered for the state (i.e., this is the case if a restored state was never
    /// accessed), this would be null.</para>
    /// </summary>
    private TypeSerializer<T>? _registeredSerializer;

    /// <summary>The restore serializer, lazily created only when the restore serializer is
    /// accessed.</summary>
    private TypeSerializer<T>? _cachedRestoredSerializer;

    private bool _isRegisteredWithIncompatibleSerializer;

    internal StateSerializerProvider(
        TypeSerializer<T>? registeredSerializer, TypeSerializerSnapshot<T>? previousSerializerSnapshot)
    {
        _registeredSerializer = registeredSerializer;
        PreviousSerializerSnapshot = previousSerializerSnapshot;
    }

    /// <summary>The previous serializer snapshot, or null if registered serializer was for a new state, not a
    /// restored one.</summary>
    public TypeSerializerSnapshot<T>? PreviousSerializerSnapshot { get; private set; }

    /// <summary>
    /// Gets the serializer that recognizes the current serialization schema of the state. This is the
    /// serializer that should be used for regular state serialization and deserialization after state has
    /// been restored.
    ///
    /// <para>If this provider was created from a restored state's serializer snapshot, while a new serializer
    /// (with a new schema) was not registered for the state (i.e., because the state was never accessed after
    /// it was restored), then the schema of state remains identical. Therefore, in this case, it is
    /// guaranteed that the serializer returned by this method is the same as the one returned by
    /// <see cref="PreviousSchemaSerializer"/>.</para>
    ///
    /// <para>If this provider was created from a serializer instance, then this always returns the that same
    /// serializer instance. If later on a snapshot of the previous serializer is supplied via
    /// <see cref="SetPreviousSerializerSnapshotForRestoredState"/>, then the initially supplied serializer
    /// instance will be checked for compatibility.</para>
    /// </summary>
    /// <returns>a serializer that reads and writes in the current schema of the state.</returns>
    public TypeSerializer<T> CurrentSchemaSerializer()
    {
        if (_registeredSerializer is null)
        {
            // if we are not yet registered with a new serializer, we can just use the restore serializer to
            // read / write the state.
            return PreviousSchemaSerializer();
        }
        if (_isRegisteredWithIncompatibleSerializer)
        {
            throw new InvalidOperationException(
                "Unable to provide a serializer with the current schema, because the restored state was "
                    + "registered with a new serializer that has incompatible schema.");
        }
        return _registeredSerializer;
    }

    /// <summary>
    /// Gets the serializer that recognizes the previous serialization schema of the state. This is the
    /// serializer that should be used for restoring the state, i.e. when the state is still in the previous
    /// serialization schema.
    ///
    /// <para>This method only returns a serializer if this provider has the previous serializer's snapshot.
    /// Otherwise, trying to access the previous schema serializer will fail with an exception.</para>
    /// </summary>
    /// <returns>a serializer that reads and writes in the previous schema of the state.</returns>
    public TypeSerializer<T> PreviousSchemaSerializer() =>
        _cachedRestoredSerializer ??= (PreviousSerializerSnapshot ?? throw new NotSupportedException(
            "This provider does not contain the state's previous serializer's snapshot. Cannot provide a "
                + "serializer for the previous schema.")).RestoreSerializer();

    /// <summary>
    /// For restored state, register a new serializer that potentially has a new serialization schema.
    ///
    /// <para>Users are allowed to register serializers for state only once. Therefore, this method is
    /// irrelevant if this provider was created with a serializer instance, since a state serializer had been
    /// registered already.</para>
    ///
    /// <para>For the case where this provider was created from a serializer snapshot, then this method should
    /// be called at most once. The new serializer will be checked for its schema compatibility with the
    /// previous serializer's schema, and returned to the caller. The caller is responsible for checking the
    /// result and react appropriately to it, as follows:</para>
    ///
    /// <list type="bullet">
    /// <item><description><see cref="TypeSerializerSchemaCompatibility.IsCompatibleAsIs"/>: nothing needs to
    /// be done. <see cref="CurrentSchemaSerializer"/> now returns the newly registered
    /// serializer.</description></item>
    /// <item><description><see cref="TypeSerializerSchemaCompatibility.IsCompatibleAfterMigration"/>: state
    /// needs to be migrated before the serializer returned by <see cref="CurrentSchemaSerializer"/> can be
    /// used. The migration should be performed by reading the state with
    /// <see cref="PreviousSchemaSerializer"/>, and then writing it again with
    /// <see cref="CurrentSchemaSerializer"/>.</description></item>
    /// <item><description><see cref="TypeSerializerSchemaCompatibility.IsIncompatible"/>: the registered
    /// serializer is incompatible. <see cref="CurrentSchemaSerializer"/> can no longer return a serializer
    /// for the state, and therefore this provider shouldn't be used anymore.</description></item>
    /// </list>
    /// </summary>
    /// <returns>the schema compatibility of the new registered serializer, with respect to the previous
    /// serializer.</returns>
    public TypeSerializerSchemaCompatibility<T> RegisterNewSerializerForRestoredState(
        TypeSerializer<T> newSerializer)
    {
        ArgumentNullException.ThrowIfNull(newSerializer);
        if (_registeredSerializer is not null)
        {
            throw new NotSupportedException(
                "A serializer has already been registered for the state; re-registration is not allowed.");
        }
        return CheckCompatibility(newSerializer, PreviousSerializerSnapshot!);
    }

    /// <summary>
    /// For restored state, set the state's previous serializer's snapshot.
    ///
    /// <para>Users are allowed to set the previous serializer's snapshot once. Therefore, this method is
    /// irrelevant if this provider was created with a serializer snapshot, since the serializer snapshot had
    /// been set already.</para>
    ///
    /// <para>For the case where this provider was created from a serializer instance, then this method should
    /// be called at most once. The initially registered state serializer will be checked for its schema
    /// compatibility with the previous serializer's schema, and returned to the caller. The caller is
    /// responsible for checking the result and react appropriately to it, see
    /// <see cref="RegisterNewSerializerForRestoredState"/>.</para>
    /// </summary>
    /// <param name="previousSerializerSnapshot">the state's previous serializer's snapshot</param>
    /// <returns>the schema compatibility of the initially registered serializer, with respect to the previous
    /// serializer.</returns>
    public TypeSerializerSchemaCompatibility<T> SetPreviousSerializerSnapshotForRestoredState(
        TypeSerializerSnapshot<T> previousSerializerSnapshot)
    {
        ArgumentNullException.ThrowIfNull(previousSerializerSnapshot);
        if (PreviousSerializerSnapshot is not null)
        {
            throw new NotSupportedException(
                "The snapshot of the state's previous serializer has already been set; cannot reset.");
        }
        PreviousSerializerSnapshot = previousSerializerSnapshot;
        return CheckCompatibility(_registeredSerializer!, previousSerializerSnapshot);
    }

    private TypeSerializerSchemaCompatibility<T> CheckCompatibility(
        TypeSerializer<T> serializer, TypeSerializerSnapshot<T> previousSerializerSnapshot)
    {
        TypeSerializerSchemaCompatibility<T> result =
            serializer.SnapshotConfiguration().ResolveSchemaCompatibility(previousSerializerSnapshot);
        _isRegisteredWithIncompatibleSerializer = result.IsIncompatible();
        _registeredSerializer =
            result.IsCompatibleWithReconfiguredSerializer() ? result.GetReconfiguredSerializer() : serializer;
        return result;
    }
}
