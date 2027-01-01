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

using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Immutable;
using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Text;
using System.Text.Json;
using System.Text.RegularExpressions;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.Common.TypeUtils;
using Microsoft.Extensions.Logging;
using InvalidProgramException = FlinkNet.Api.Common.InvalidProgramException;

namespace FlinkNet.Util;

/// <summary>
/// Copies an object together with everything that it refers to. This is how each parallel instance of an
/// operator gets its own function, without any state that it would share with the others.
///
/// <para>PORT NOTE: Java serializes and deserializes the object instead, for which all classes have to
/// implement <c>Serializable</c>. .NET can't serialize lambdas, so the port copies the objects in memory,
/// field by field:</para>
/// <list type="bullet">
/// <item><description>As in Java, no constructor is called. Fields with
/// <see cref="NonSerializedAttribute"/>, which stands in for <c>transient</c>, have their default value in
/// the copy.</description></item>
/// <item><description>A lambda is copied together with the variables that it uses. The compiler keeps the
/// variables of all lambdas of a scope in one object, the closure. What only the other lambdas use is left
/// out, just as Java's <c>ClosureCleaner</c> leaves out an unused reference to the enclosing
/// object. A compiled expression is shared.</description></item>
/// <item><description>Objects that never change, such as strings and types, are shared. So are loggers and
/// other objects that are made for being shared.</description></item>
/// <item><description>An object that has to be disposed holds a resource, such as a file, a connection or a
/// timer, which can only have one owner. If it belongs to .NET, or derives from a class of .NET, it can't be
/// copied. The same is true of threads and of native pointers.</description></item>
/// </list>
/// </summary>
internal sealed class ObjectCopier
{
    private static readonly Func<object, object> CloneShallowly = typeof(object)
        .GetMethod(nameof(MemberwiseClone), BindingFlags.Instance | BindingFlags.NonPublic)!
        .CreateDelegate<Func<object, object>>();

    /// <summary>The copied objects by their originals.</summary>
    private readonly Dictionary<object, Node> _nodes = new(ReferenceEqualityComparer.Instance);

    /// <summary>The copied objects whose fields still refer to the original objects. If the object is a
    /// closure, only the variables of the given lambda are missing, or all of them without a
    /// lambda.</summary>
    private readonly Queue<(Node Node, MethodInfo? Lambda)> _incompleteCopies = new();

    /// <summary>The copied hash tables, whose keys may have another hash code than the original
    /// ones.</summary>
    private readonly List<object> _hashTables = [];

    /// <summary>The copied objects with a finalizer, which must not run before they are complete.</summary>
    private readonly List<object> _finalizableCopies = [];

    private ObjectCopier()
    {
    }

    /// <summary>Copies the given object together with everything that it refers to.</summary>
    /// <exception cref="InvalidProgramException">If one of the objects can't be copied.</exception>
    public static object Copy(object original)
    {
        var copier = new ObjectCopier();
        object copy = copier.CopyReference(original, null, null)!;
        while (copier._incompleteCopies.TryDequeue(out (Node Node, MethodInfo? Lambda) incomplete))
        {
            copier.CopyMembers(incomplete.Node, incomplete.Lambda);
        }

        // An object is found before those that it refers to. In reverse order, keys that are hash tables
        // themselves are complete when their hash code is needed.
        for (int i = copier._hashTables.Count - 1; i >= 0; i--)
        {
            Rehash(copier._hashTables[i]);
        }

        copier._finalizableCopies.ForEach(GC.ReRegisterForFinalize);
        return copy;
    }

    /// <summary>Returns the copy of an object. The fields of a new copy are only copied later, so that a long
    /// chain of objects doesn't need a large stack.</summary>
    /// <param name="original">The object to copy.</param>
    /// <param name="parent">The object that refers to it.</param>
    /// <param name="field">The field of the parent that refers to it.</param>
    /// <param name="index">The position in the parent if that is an array.</param>
    /// <param name="lambda">The lambda that needs the object, if this is a closure.</param>
    private object? CopyReference(
        object? original, Node? parent, FieldInfo? field, int index = -1, MethodInfo? lambda = null)
    {
        if (original is null)
        {
            return null;
        }

        CopyPlan plan = CopyPlan.Of(original.GetType());
        if (plan.Kind == CopyKind.Shared)
        {
            return original;
        }

        if (!_nodes.TryGetValue(original, out Node? node))
        {
            node = new Node(original, parent, field, index);
            node.Copy = CreateCopy(node, plan);
            _nodes.Add(original, node);
        }

        if (plan.Kind == CopyKind.Closure && !node.HasAllVariables)
        {
            node.HasAllVariables = lambda is null;
            _incompleteCopies.Enqueue((node, lambda));
        }

        return node.Copy;
    }

    private object CreateCopy(Node node, CopyPlan plan)
    {
        object original = node.Original;
        switch (plan.Kind)
        {
            case CopyKind.NotCopyable:
                throw NotCopyable(node);
            case CopyKind.Delegate:
                return CopyDelegate((Delegate)original, node);
            case CopyKind.Serializer:
                return ((TypeSerializer)original).UntypedDuplicate();
            case CopyKind.Closure:
                object closure = CloneShallowly(original);
                Array.ForEach(plan.FieldsToCopy, variable => variable.SetValue(closure, null));
                return closure;
        }

        if (plan.HasFinalizer)
        {
            EnsureNoPointers(original, plan, node);
        }

        object copy = CloneShallowly(original);
        if (plan.HasFinalizer)
        {
            // Until the copy is complete, it refers to what belongs to the original object. If the copying
            // fails, the finalizer would release that.
            GC.SuppressFinalize(copy);
            _finalizableCopies.Add(copy);
        }

        if (plan.HasMembersToCopy)
        {
            _incompleteCopies.Enqueue((node, null));
        }

        if (plan.IsHashTable)
        {
            _hashTables.Add(copy);
        }

        return copy;
    }

    /// <summary>
    /// Throws an exception if an object has a native pointer, before it is copied. A weak reference releases
    /// its handle without a finalizer when it is garbage, so there must never be a second object with the same
    /// handle. Otherwise, .NET would use the handle for two things at once.
    /// </summary>
    private static void EnsureNoPointers(
        object original, CopyPlan plan, Node node, FieldInfo? structField = null)
    {
        foreach (FieldInfo field in plan.FieldsToCopy.Where(field => field.FieldType.IsValueType))
        {
            if (field.GetValue(original) is { } value)
            {
                CopyPlan structPlan = GetPlanOfStruct(value, node, structField ?? field, -1);
                EnsureNoPointers(value, structPlan, node, structField ?? field);
            }
        }
    }

    private Delegate CopyDelegate(Delegate original, Node node)
    {
        Delegate[] invocations = original.GetInvocationList();
        if (invocations.Length > 1)
        {
            return Delegate.Combine(
                Array.ConvertAll(invocations, single => (Delegate?)CopyReference(single, node, null)))!;
        }

        // The delegate of a static method has no state. That of a compiled expression can't be bound to
        // another object.
        MethodInfo method = original.Method;
        if (original.Target is not { } target || method.DeclaringType is null)
        {
            return original;
        }

        object targetCopy = CopyReference(target, node, null, lambda: method)!;
        return ReferenceEquals(targetCopy, target)
            ? original
            : Delegate.CreateDelegate(original.GetType(), targetCopy, method);
    }

    private void CopyMembers(Node node, MethodInfo? lambda)
    {
        if (node.Copy is not Array array)
        {
            CopyFields(node.Original, node.Copy, CopyPlan.Of(node.Original.GetType()), node, lambda: lambda);
            return;
        }

        if (array is object?[] references)
        {
            for (int i = 0; i < references.Length; i++)
            {
                references[i] = CopyReference(references[i], node, null, i);
            }

            return;
        }

        Type elementType = array.GetType().GetElementType()!;
        int[] indices = new int[array.Rank];
        for (int i = 0; i < array.Length; i++)
        {
            int remainder = i;
            for (int dimension = array.Rank - 1; dimension >= 0; dimension--)
            {
                (remainder, int position) = Math.DivRem(remainder, array.GetLength(dimension));
                indices[dimension] = position + array.GetLowerBound(dimension);
            }

            array.SetValue(CopyMember(array.GetValue(indices), elementType, node, null, i, null), indices);
        }
    }

    /// <summary>Copies the fields of an object or a struct. A struct has no node of its own, so the node is
    /// the object that contains it, in the given field or at the given position of an array.</summary>
    private void CopyFields(
        object original,
        object copy,
        CopyPlan plan,
        Node node,
        FieldInfo? structField = null,
        int structIndex = -1,
        MethodInfo? lambda = null)
    {
        foreach (FieldInfo field in plan.FieldsToReset)
        {
            field.SetValue(copy, null);
        }

        foreach (FieldInfo field in LambdaInspector.GetUsedVariables(plan.FieldsToCopy, lambda))
        {
            object? value = CopyMember(
                field.GetValue(original), field.FieldType, node, structField ?? field, structIndex, lambda);
            field.SetValue(copy, value);
        }
    }

    private object? CopyMember(
        object? value, Type declaredType, Node node, FieldInfo? field, int index, MethodInfo? lambda)
    {
        if (value is null || !declaredType.IsValueType)
        {
            return CopyReference(value, node, field, index, lambda);
        }

        // reflection has returned a new copy of the struct, which can be changed
        CopyFields(value, value, GetPlanOfStruct(value, node, field, index), node, field, index);
        return value;
    }

    /// <summary>Returns how to copy a struct, or throws an exception if it can't be copied.</summary>
    private static CopyPlan GetPlanOfStruct(object value, Node node, FieldInfo? field, int index)
    {
        CopyPlan plan = CopyPlan.Of(value.GetType());
        bool isPointer = value is nint pointer ? pointer != 0 : value is nuint unsigned && unsigned != 0;
        return plan.Kind == CopyKind.NotCopyable || isPointer
            ? throw NotCopyable(new Node(value, node, field, index))
            : plan;
    }

    // ------------------------------------------------------------------------
    //  Hash tables
    // ------------------------------------------------------------------------

    /// <summary>
    /// Inserts the entries of a hash table again. The hash code of a key without its own
    /// <c>GetHashCode</c> depends on the object, so the copied keys would not be found otherwise.
    /// </summary>
    private static void Rehash(object copy)
    {
        if (copy is Hashtable table)
        {
            var entries = new DictionaryEntry[table.Count];
            table.CopyTo(entries, 0);
            table.Clear();
            Array.ForEach(entries, entry => table[entry.Key] = entry.Value);
            return;
        }

        Type type = CopyPlan.FindHashTableType(copy.GetType())!;
        typeof(ObjectCopier)
            .GetMethod(
                "Rehash" + type.Name[..type.Name.IndexOf('`')], BindingFlags.Static | BindingFlags.NonPublic)!
            .MakeGenericMethod(type.GetGenericArguments())
            .Invoke(null, BindingFlags.DoNotWrapExceptions, null, [copy], null);
    }

    private static void RehashDictionary<TKey, TValue>(Dictionary<TKey, TValue> copy)
        where TKey : notnull
    {
        KeyValuePair<TKey, TValue>[] entries = [.. copy];
        copy.Clear();
        Array.ForEach(entries, entry => copy[entry.Key] = entry.Value);
    }

    private static void RehashConcurrentDictionary<TKey, TValue>(ConcurrentDictionary<TKey, TValue> copy)
        where TKey : notnull
    {
        KeyValuePair<TKey, TValue>[] entries = [.. copy];
        copy.Clear();
        Array.ForEach(entries, entry => copy[entry.Key] = entry.Value);
    }

    private static void RehashHashSet<T>(HashSet<T> copy)
    {
        T[] elements = [.. copy];
        copy.Clear();
        copy.UnionWith(elements);
    }

    private static void RehashImmutableDictionary<TKey, TValue>(ImmutableDictionary<TKey, TValue> copy)
        where TKey : notnull =>
        ReplaceContent(
            copy, ImmutableDictionary.CreateRange(copy.KeyComparer, copy.ValueComparer, copy.ToArray()));

    private static void RehashImmutableHashSet<T>(ImmutableHashSet<T> copy) =>
        ReplaceContent(copy, ImmutableHashSet.CreateRange(copy.KeyComparer, copy.ToArray()));

    private static void RehashFrozenDictionary<TKey, TValue>(FrozenDictionary<TKey, TValue> copy)
        where TKey : notnull => ReplaceContent(copy, copy.ToArray().ToFrozenDictionary(copy.Comparer));

    private static void RehashFrozenSet<T>(FrozenSet<T> copy) =>
        ReplaceContent(copy, copy.ToArray().ToFrozenSet(copy.Comparer));

    /// <summary>Replaces the content of a collection that has no methods for it.</summary>
    private static void ReplaceContent(object copy, object newContent)
    {
        // the kind of a frozen collection only depends on its size and on the type of its keys
        foreach (FieldInfo field in CopyPlan.GetInstanceFields(newContent.GetType()))
        {
            field.SetValue(copy, field.GetValue(newContent));
        }
    }

    // ------------------------------------------------------------------------
    //  Error messages
    // ------------------------------------------------------------------------

    private static InvalidProgramException NotCopyable(Node failedNode)
    {
        const string solution = " Please create such an object in the Open method of a rich function instead";
        string failure = failedNode.Original is nint or nuint
            ? "a native pointer"
            : $"an object of the type {failedNode.Original.GetType()}";
        if (failedNode.Parent is null)
        {
            return new InvalidProgramException(
                $"An object of the type {failedNode.Original.GetType()} can't be copied.{solution}.");
        }

        // the message only has to lead from the innermost function to the object
        var path = new List<Node> { failedNode, failedNode.Parent };
        while (path[^1].Parent is { } parent && path[^1].Original is not (IFunction or Delegate))
        {
            path.Add(parent);
        }

        path.Reverse();
        string location = DescribePath(path);
        MethodInfo? method = (path[0].Original as Delegate)?.Method;
        string function = method is null
            ? $"the class {path[0].Original.GetType()}"
            : LambdaInspector.Describe(method);
        string holder = location.Length == 0 ? "it" : $"'{location}'";
        string message =
            $"Each parallel instance of an operator needs its own copy of a function, but {function} can't "
                + $"be copied, because {holder} holds {failure}.{solution}";
        if (method is null)
        {
            message += ", and exclude the field from the copy with [NonSerialized]";
        }
        else if (LambdaInspector.IsLambda(method) && location.StartsWith("this.", StringComparison.Ordinal))
        {
            message += ". If the lambda only needs other fields of its object, assign them to local "
                + "variables first and use those in the lambda";
        }

        return new InvalidProgramException(message + ".");
    }

    private static string DescribePath(List<Node> path)
    {
        // a lambda that uses no variables of its scope is a method of the object that contains it
        bool startsWithThis = path.Count > 2 && path[0].Original is Delegate
            && !LambdaInspector.IsClosure(path[1].Original.GetType());
        var description = new StringBuilder(startsWithThis ? "this" : "");
        for (int i = 1; i < path.Count; i++)
        {
            object owner = path[i - 1].Original;
            if (path[i].Field is { } field && !CopyPlan.IsFrameworkType(owner.GetType()))
            {
                string name = LambdaInspector.GetSourceName(field);
                description.Append(description.Length > 0 && name.Length > 0 ? "." : "").Append(name);
            }
            else if (owner is IEnumerable and not Array)
            {
                description.Append("[...]");
            }
            else if (path[i].Index >= 0 && path[i - 1].Field is { } arrayField
                && !CopyPlan.IsFrameworkType(arrayField.DeclaringType!))
            {
                description.Append(CultureInfo.InvariantCulture, $"[{path[i].Index}]");
            }
        }

        return description.ToString();
    }

    /// <summary>An object with its copy and the way on which it was found.</summary>
    private sealed class Node(object original, Node? parent, FieldInfo? field, int index)
    {
        public object Original { get; } = original;

        public object Copy { get; set; } = original;

        /// <summary>The object that refers to this one.</summary>
        public Node? Parent { get; } = parent;

        /// <summary>The field of the parent.</summary>
        public FieldInfo? Field { get; } = field;

        /// <summary>The position in the parent if it is an array, otherwise -1.</summary>
        public int Index { get; } = index;

        /// <summary>Whether a closure has all of its variables, or will have them. This is the case if
        /// something else than a lambda refers to it, such as an iterator.</summary>
        public bool HasAllVariables { get; set; }
    }

    private enum CopyKind
    {
        Shared,
        Members,
        Closure,
        Delegate,
        Serializer,
        NotCopyable,
    }

    /// <summary>What has to be done in order to copy an object of a type.</summary>
    private sealed class CopyPlan
    {
        /// <summary>How many types are checked at most for a field. The structs in a collection can refer to
        /// ever new types, such as <c>Node&lt;T&gt;</c> with a list of
        /// <c>Node&lt;Node&lt;T&gt;&gt;</c>.</summary>
        private const int MaxCheckedTypes = 100;

        private static readonly ConditionalWeakTable<Type, CopyPlan> Plans = [];

        /// <summary>Types whose objects never change, or that are made for being shared. The same is true of
        /// their subclasses.</summary>
        private static readonly Type[] SharedTypes =
        [
            typeof(string), typeof(MemberInfo), typeof(Assembly), typeof(Module), typeof(Uri),
            typeof(Version), typeof(Regex), typeof(Encoding), typeof(TimeZoneInfo), typeof(CultureInfo),
            typeof(CompareInfo), typeof(TextInfo), typeof(NumberFormatInfo), typeof(DateTimeFormatInfo),
            typeof(DBNull), typeof(Missing), typeof(TaskScheduler), typeof(JsonSerializerOptions),
            typeof(ILogger), typeof(ILoggerFactory), typeof(TypeInformation),
        ];

        /// <summary>Collections that never change, if their elements don't.</summary>
        private static readonly HashSet<Type> ImmutableCollections =
        [
            typeof(ImmutableArray<>), typeof(ImmutableList<>), typeof(ImmutableHashSet<>),
            typeof(ImmutableSortedSet<>), typeof(ImmutableDictionary<,>),
            typeof(ImmutableSortedDictionary<,>), typeof(ImmutableQueue<>), typeof(ImmutableStack<>),
            typeof(FrozenSet<>), typeof(FrozenDictionary<,>),
        ];

        private static readonly HashSet<Type> HashTables =
        [
            typeof(Dictionary<,>), typeof(HashSet<>), typeof(ConcurrentDictionary<,>),
            typeof(ImmutableDictionary<,>), typeof(ImmutableHashSet<>), typeof(FrozenDictionary<,>),
            typeof(FrozenSet<>),
        ];

        private CopyPlan(CopyKind kind) => Kind = kind;

        public CopyKind Kind { get; }

        /// <summary>The fields that refer to other objects, or that could contain a native pointer.</summary>
        public FieldInfo[] FieldsToCopy { get; private init; } = [];

        /// <summary>The fields that must not be copied.</summary>
        public FieldInfo[] FieldsToReset { get; private init; } = [];

        /// <summary>Whether something is left to do after the object itself was copied.</summary>
        public bool HasMembersToCopy { get; private init; }

        public bool HasFinalizer { get; private init; }

        public bool IsHashTable { get; private init; }

        public static CopyPlan Of(Type type) => Plans.GetValue(type, Create);

        private static CopyPlan Create(Type type)
        {
            if (IsShared(type, []))
            {
                return new CopyPlan(CopyKind.Shared);
            }

            if (type.IsArray)
            {
                Type elementType = type.GetElementType()!;
                return elementType.IsPointer || elementType.IsFunctionPointer
                    ? new CopyPlan(CopyKind.NotCopyable)
                    : new CopyPlan(CopyKind.Members) { HasMembersToCopy = HasToBeCopied(elementType) };
            }

            if (type.IsAssignableTo(typeof(Delegate)))
            {
                return new CopyPlan(CopyKind.Delegate);
            }

            if (type.IsAssignableTo(typeof(TypeSerializer)))
            {
                return new CopyPlan(CopyKind.Serializer);
            }

            FieldInfo[] fields = [.. GetInstanceFields(type)];
            FieldInfo[] fieldsToReset = IsFrameworkType(type) ? [] : [.. fields.Where(IsNotSerialized)];
            FieldInfo[] fieldsToCopy =
                [.. fields.Except(fieldsToReset).Where(field => HasToBeCopied(field.FieldType))];
            if (IsBoundToResource(type)
                || fieldsToCopy.Any(field => field.FieldType.IsPointer || field.FieldType.IsFunctionPointer)
                || (fieldsToCopy.Length > 0 && type.IsDefined(typeof(InlineArrayAttribute))))
            {
                return new CopyPlan(CopyKind.NotCopyable);
            }

            return new CopyPlan(LambdaInspector.IsClosure(type) ? CopyKind.Closure : CopyKind.Members)
            {
                FieldsToCopy = fieldsToCopy,
                FieldsToReset = fieldsToReset,
                HasMembersToCopy = fieldsToCopy.Length > 0 || fieldsToReset.Length > 0,
                HasFinalizer = OverridesFinalizer(type),
                IsHashTable = type.IsAssignableTo(typeof(Hashtable))
                    || (FindHashTableType(type) is { } hashTable
                        && HasToBeCopied(hashTable.GetGenericArguments()[0])),
            };
        }

        /// <summary>Whether a field with the given type could refer to an object that must not be
        /// shared.</summary>
        private static bool HasToBeCopied(Type type) => HasToBeCopied(type, []);

        /// <param name="type">The type of a field.</param>
        /// <param name="checkedTypes">The types that this search has already checked, or still checks, since
        /// a struct can contain itself if there is a collection in between. The search ends at the first type
        /// that has to be copied, so the types in this set don't have to be checked again.</param>
        private static bool HasToBeCopied(Type type, HashSet<Type> checkedTypes)
        {
            if (!checkedTypes.Add(type))
            {
                return false;
            }

            return type == typeof(nint) || type == typeof(nuint) || checkedTypes.Count > MaxCheckedTypes
                || (!IsShared(type, checkedTypes)
                    && (!type.IsValueType || HasFieldsToCopy(type, checkedTypes)));
        }

        private static bool HasFieldsToCopy(Type type, HashSet<Type> checkedTypes)
        {
            bool isFrameworkType = IsFrameworkType(type);
            return GetInstanceFields(type).Any(
                field => (!isFrameworkType && IsNotSerialized(field))
                    || HasToBeCopied(field.FieldType, checkedTypes));
        }

        private static bool IsNotSerialized(FieldInfo field) =>
            field.IsDefined(typeof(NonSerializedAttribute));

        private static bool OverridesFinalizer(Type type) =>
            type.GetMethod("Finalize", BindingFlags.Instance | BindingFlags.NonPublic, Type.EmptyTypes)!
                .DeclaringType != typeof(object);

        private static bool IsShared(Type type, HashSet<Type> checkedTypes)
        {
            if (type.IsPrimitive || type.IsEnum || Array.Exists(SharedTypes, type.IsAssignableTo))
            {
                return true;
            }

            if (FindGenericType(type, ImmutableCollections) is { } collection)
            {
                return !Array.Exists(
                    collection.GetGenericArguments(), element => HasToBeCopied(element, checkedTypes));
            }

            // comparers without settings, such as EqualityComparer<T>.Default, are compared by reference
            return !type.IsAbstract && !type.IsValueType && IsFrameworkType(type)
                && (type.IsAssignableTo(typeof(IEqualityComparer)) || type.IsAssignableTo(typeof(IComparer)))
                && !HasFieldsToCopy(type, checkedTypes);
        }

        /// <summary>Whether the class is one of .NET, or derives from one, that has to be disposed.
        /// Enumerators can be disposed as well, but most of them hold no resource.</summary>
        private static bool IsBoundToResource(Type type)
        {
            if (type.IsValueType)
            {
                return false;
            }

            Type frameworkType = type;
            while (!IsFrameworkType(frameworkType))
            {
                frameworkType = frameworkType.BaseType!;
            }

            return frameworkType == typeof(Thread) || frameworkType.IsAssignableTo(typeof(IAsyncDisposable))
                || (frameworkType.IsAssignableTo(typeof(IDisposable))
                    && !frameworkType.IsAssignableTo(typeof(IEnumerator)));
        }

        public static Type? FindHashTableType(Type type) => FindGenericType(type, HashTables);

        /// <summary>Returns the type itself or its base class that is one of the given generic
        /// types.</summary>
        private static Type? FindGenericType(Type type, HashSet<Type> genericTypes)
        {
            Type? current = type;
            while (current is not null
                && !(current.IsGenericType && genericTypes.Contains(current.GetGenericTypeDefinition())))
            {
                current = current.BaseType;
            }

            return current;
        }

        public static IEnumerable<FieldInfo> GetInstanceFields(Type type)
        {
            for (Type? current = type; current is not null; current = current.BaseType)
            {
                foreach (FieldInfo field in current.GetFields(
                    BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic
                        | BindingFlags.DeclaredOnly))
                {
                    yield return field;
                }
            }
        }

        public static bool IsFrameworkType(Type type)
        {
            string name = type.Assembly.GetName().Name ?? "";
            return name.StartsWith("System.", StringComparison.Ordinal)
                || name.StartsWith("Microsoft.", StringComparison.Ordinal)
                || name is "System" or "mscorlib" or "netstandard" or "WindowsBase";
        }
    }
}
