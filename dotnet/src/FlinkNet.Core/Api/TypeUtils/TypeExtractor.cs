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

using System.Collections.Concurrent;
using System.Reflection;
using FlinkNet.Annotations;
using FlinkNet.Api.Common.Functions;
using FlinkNet.Api.Common.TypeInfo;
using FlinkNet.Api.TypeUtils.Runtime;
using FlinkNet.Types;
using Microsoft.Extensions.Logging;
using Tuple = FlinkNet.Api.Tuples.Tuple;
using Tuple0 = FlinkNet.Api.Tuples.Tuple0;

namespace FlinkNet.Api.TypeUtils;

/// <summary>
/// A utility for reflection analysis on types, to create their type information. It supports basic
/// types (see <see cref="BasicTypeInfo"/>), dates and times, enums, <see cref="IValue"/> types, tuples,
/// arrays and collections of supported types, POJOs (see <see cref="PojoTypeInfo{T}"/>), and all types
/// with a <see cref="TypeInfoFactory{T}"/>, such as <see cref="Either{TLeft, TRight}"/>. The type of a
/// <see cref="Row"/> does not tell those of its fields, so they have to be specified, see
/// <see cref="RowTypeInfo"/>.
///
/// <para>The collections are <c>List&lt;T&gt;</c>, <c>Dictionary&lt;TKey, TValue&gt;</c>,
/// <c>HashSet&lt;T&gt;</c> and their interfaces. Serialization does not preserve the class of a
/// collection in a field with the type of an interface, nor the comparer of a dictionary or
/// set.</para>
///
/// <para>PORT NOTE: Java uses Kryo for every type that it does not know. Kryo is a Java library
/// without a .NET counterpart, so these types are an error here. Java also uses it for classes such as
/// <c>ArrayList</c> and for collections of generic types, which the port supports.</para>
///
/// <para>PORT NOTE: Java's generic types are erased at runtime, so most of Java's class works out
/// the types that a function returns. In .NET, the type is all that is needed, also for a generic
/// type. <see cref="CreateTypeInfo(Type)"/> therefore stands in for <c>getForClass</c>, too.</para>
/// </summary>
[Public]
public static class TypeExtractor
{
    private static readonly ILogger Log = FlinkLogging.CreateLogger(typeof(TypeExtractor));

    // --------------------------------------------------------------------------------------------
    //  TypeInfoFactory registry
    // --------------------------------------------------------------------------------------------

    private static readonly ConcurrentDictionary<Type, Type> RegisteredTypeInfoFactories = new();

    /// <summary>
    /// Registers a type information factory globally for a certain type. Every following type
    /// extraction operation will use the provided factory for this type. The factory will have the
    /// highest precedence for this type. In a hierarchy of types the registered factory has higher
    /// precedence than attributes at the same level but lower precedence than factories defined
    /// down the hierarchy.
    ///
    /// <para>PORT NOTE: Java also rejects a factory that is already registered for the type, so only
    /// one environment per process can use a configuration with a factory. Here, registering it again
    /// has no effect. Java also does not pass the generic parameters of the type to a registered
    /// factory.</para>
    /// </summary>
    /// <param name="t">type for which a new factory is registered; the definition of a generic type,
    /// such as <c>typeof(Option&lt;&gt;)</c>, stands for all types with this definition</param>
    /// <param name="factory">class of the <see cref="TypeInfoFactory{T}"/> that will produce the type
    /// information</param>
    /// <exception cref="InvalidTypesException">If another factory is registered for the
    /// type.</exception>
    [Internal]
    public static void RegisterFactory(Type t, Type factory)
    {
        ArgumentNullException.ThrowIfNull(t);
        ArgumentNullException.ThrowIfNull(factory);

        if (GetTargetType(factory) == null)
        {
            throw new ArgumentException("Class is not a TypeInfoFactory.");
        }
        if (RegisteredTypeInfoFactories.GetOrAdd(t, factory) != factory)
        {
            throw new InvalidTypesException(
                "A TypeInfoFactory for type '" + t + "' is already registered.");
        }
    }

    // --------------------------------------------------------------------------------------------
    //  Create type information
    // --------------------------------------------------------------------------------------------

    private const string TupleWithoutGenerics = "Tuple needs to be parameterized by using generics.";

    private const string UnsupportedType =
        "Only basic types such as int, string, decimal and DateTime, enums, IValue types, tuples such as"
            + " Tuple2, POJOs, which are public classes or records, arrays, List, Dictionary, HashSet and"
            + " their interfaces, and types with a TypeInfoFactory are supported.";

    private const string SpecifyRowFields =
        "Specify the types of the fields, for example with Types.Row(Types.String, Types.Int).";

    private static readonly Dictionary<Type, Type> CollectionTypeInfos = new()
    {
        [typeof(IList<>)] = typeof(NullableListTypeInfo<>),
        [typeof(IDictionary<,>)] = typeof(NullableMapTypeInfo<,>),
        [typeof(ISet<>)] = typeof(NullableSetTypeInfo<>),
    };

    /// <inheritdoc cref="CreateTypeInfo(Type)"/>
    /// <typeparam name="T">The type.</typeparam>
    public static TypeInformation<T> CreateTypeInfo<T>() => (TypeInformation<T>)CreateTypeInfo(typeof(T));

    /// <summary>Creates the type information of a type.</summary>
    /// <param name="t">The type.</param>
    /// <returns>The type information, which is a <see cref="TypeInformation{T}"/> for the
    /// type.</returns>
    /// <exception cref="InvalidTypesException">If the type, or the type of one of its fields, is not
    /// supported.</exception>
    public static TypeInformation CreateTypeInfo(Type t)
    {
        ArgumentNullException.ThrowIfNull(t);
        return CreateTypeInfo(new Position(t));
    }

    /// <summary>
    /// Creates the type information of the type of an object.
    ///
    /// <para>The types of a <see cref="Row"/>'s fields are those of their values. The row has to operate
    /// in position-based field mode, and none of its fields can be null.</para>
    ///
    /// <para>PORT NOTE: Java also takes the types of a tuple's fields from their values. In .NET, the type
    /// of the tuple contains them, except for those of a row in a field. For the same reason, the type
    /// information of an <see cref="Either{TLeft, TRight}"/> can be created from an object, too. If a field
    /// of a row is null, Java uses Kryo for the row.</para>
    /// </summary>
    /// <param name="value">The object.</param>
    /// <returns>The type information, which is a <see cref="TypeInformation{T}"/> for the type of the
    /// object, or for <see cref="Either{TLeft, TRight}"/> if the object is a Left or a Right.</returns>
    /// <exception cref="InvalidTypesException">If the type of the object is not
    /// supported.</exception>
    public static TypeInformation GetForObject(object value)
    {
        ArgumentNullException.ThrowIfNull(value);
        if (value is Row row && GetTypeInfoFactory(typeof(Row)) is null)
        {
            return new RowTypeInfo(
                Enumerable.Range(0, row.Arity).Select(pos => GetForField(row, pos)).ToArray());
        }
        Type type = value.GetType();
        return CreateTypeInfo(
            type.BaseType is { IsGenericType: true } baseType
                && baseType.GetGenericTypeDefinition() == typeof(Either<,>)
                    ? baseType
                    : type);
    }

    private static TypeInformation GetForField(Row row, int pos) =>
        row.GetField(pos) is { } field
            ? GetForObject(field)
            : throw new InvalidTypesException(
                $"Cannot create type information for the row, because its field at position {pos} is null. "
                    + SpecifyRowFields);

    /// <summary>Creates the type information of the elements of a collection, or of the values of a state.
    /// Unlike the type that type information is requested for, their type can be nullable.</summary>
    /// <typeparam name="T">The type of the elements.</typeparam>
    /// <param name="containerType">The type of the collection or state descriptor.</param>
    /// <exception cref="InvalidTypesException">If the type of the elements is not
    /// supported.</exception>
    internal static TypeInformation<T> CreateElementTypeInfo<T>(Type containerType) =>
        (TypeInformation<T>)CreateTypeInfo(Position.OfElement(typeof(T), new Position(containerType)));

    private static TypeInformation CreateTypeInfo(Position position)
    {
        Type t = position.Type;

        if (t.ContainsGenericParameters)
        {
            throw position.CreateException(
                typeof(Tuple).IsAssignableFrom(t)
                    ? TupleWithoutGenerics
                    : "Its generic parameters are not specified.");
        }

        // PORT NOTE: for a tuple, Java fails with a StackOverflowError, which would end the process in
        // .NET. For a POJO, it uses Kryo.
        if (position.IsNestedInSameType)
        {
            throw position.CreateException("The type contains itself.");
        }
        if (position.IsGrowing)
        {
            throw position.CreateException("The type contains itself with larger and larger type arguments.");
        }

        if (CreateTypeInfoFromFactory(position) is { } typeInfo)
        {
            return typeInfo;
        }
        if (t == typeof(Row))
        {
            // PORT NOTE: Java uses Kryo
            throw position.CreateException("The type of a row does not contain those of its fields. "
                + SpecifyRowFields);
        }
        if (typeof(Tuple).IsAssignableFrom(t))
        {
            return CreateTupleTypeInfo(position);
        }
        if (t.IsArray)
        {
            return CreateArrayTypeInfo(position);
        }
        // PORT NOTE: Java does not look for LocalTimeTypeInfo, and uses Kryo for these dates and times
        if ((BasicTypeInfo.GetInfoFor(t) ?? LocalTimeTypeInfo.GetInfoFor(t)) is { } basicTypeInfo)
        {
            return basicTypeInfo;
        }
        if (typeof(IValue).IsAssignableFrom(t))
        {
            CheckForInstantiation(position);
            return ValueTypeInfo.GetValueTypeInfo(t);
        }
        if (t.IsEnum)
        {
            return Instantiate(typeof(EnumTypeInfo<>).MakeGenericType(t));
        }

        if (Nullable.GetUnderlyingType(t) is { } underlyingType)
        {
            if (position.Parent == null)
            {
                throw position.CreateException(
                    $"Only fields, elements and state can be nullable. Use '{underlyingType}' instead.");
            }
            return Instantiate(
                typeof(ConvertedTypeInfo<,>).MakeGenericType(t, underlyingType),
                CreateTypeInfo(position with { Type = underlyingType }));
        }

        if (CreateCollectionTypeInfo(position) is { } collectionTypeInfo)
        {
            return collectionTypeInfo;
        }

        return t.IsClass && !t.HasElementType && !IsSystemType(t)
            ? CreatePojoTypeInfo(position)
            : throw position.CreateException(UnsupportedType);
    }

    /// <summary>Whether a class belongs to .NET itself. Most of these keep their data in private
    /// fields.</summary>
    private static bool IsSystemType(Type t) =>
        t.Namespace is "System" || t.Namespace?.StartsWith("System.") == true;

    private static TypeInformation CreateTupleTypeInfo(Position position)
    {
        Type t = position.Type;
        if (t == typeof(Tuple))
        {
            throw position.CreateException(
                "Usage of class Tuple as a type is not allowed. "
                    + "Use a concrete subclass (e.g. Tuple1, Tuple2, etc.) instead.");
        }
        CheckForInstantiation(position);

        // the generic parameters of the immediate child of Tuple are the types of the fields
        Type immediateChild = GetTypeHierarchy(t).First(type => type.BaseType == typeof(Tuple));
        if (!immediateChild.IsGenericType && immediateChild != typeof(Tuple0))
        {
            throw position.CreateException(TupleWithoutGenerics);
        }
        Type[] fieldTypes = immediateChild.GetGenericArguments();

        if (HasAdditionalMember(t, fieldTypes.Length))
        {
            return CreatePojoTypeInfo(position);
        }

        TypeInformation[] fieldTypeInfos = fieldTypes
            .Select((type, pos) => CreateTypeInfo(Position.OfField(type, "F" + pos, position)))
            .ToArray();
        try
        {
            return Instantiate(typeof(TupleTypeInfo<>).MakeGenericType(t), [fieldTypeInfos]);
        }
        catch (ArgumentException e)
        {
            // a custom child of Tuple whose fields do not have the types of its generic parameters
            throw position.CreateException(e.Message);
        }
    }

    private static TypeInformation CreateArrayTypeInfo(Position position)
    {
        Type t = position.Type;
        if (!t.IsSZArray)
        {
            // PORT NOTE: Java has no such arrays
            throw position.CreateException(
                "Use an array of arrays such as int[][] instead of a multidimensional array.");
        }
        if ((PrimitiveArrayTypeInfo.GetInfoFor(t) ?? BasicArrayTypeInfo.GetInfoFor(t)) is { } typeInfo)
        {
            return typeInfo;
        }
        Type componentType = t.GetElementType()!;
        return Instantiate(
            typeof(ObjectArrayTypeInfo<,>).MakeGenericType(t, componentType),
            CreateTypeInfo(Position.OfElement(componentType, position)));
    }

    /// <summary>Returns null if the type is not a supported collection.</summary>
    private static TypeInformation? CreateCollectionTypeInfo(Position position)
    {
        Type t = position.Type;
        Type serializedType = TypeConversion.GetSerializedType(t);
        if (!serializedType.IsGenericType
            || !CollectionTypeInfos.TryGetValue(
                serializedType.GetGenericTypeDefinition(), out Type? typeInfoDefinition))
        {
            return null;
        }

        Type[] elementTypes = serializedType.GetGenericArguments();
        TypeInformation typeInfo = Instantiate(
            typeInfoDefinition.MakeGenericType(elementTypes),
            Array.ConvertAll(elementTypes, type => CreateTypeInfo(Position.OfElement(type, position))));
        return serializedType == t
            ? typeInfo
            : Instantiate(typeof(ConvertedTypeInfo<,>).MakeGenericType(t, serializedType), typeInfo);
    }

    private static TypeInformation Instantiate(Type typeInfo, params object[] arguments) =>
        (TypeInformation)Activator.CreateInstance(
            typeInfo,
            BindingFlags.Instance
                | BindingFlags.Public
                | BindingFlags.NonPublic
                | BindingFlags.DoNotWrapExceptions,
            binder: null,
            arguments,
            culture: null)!;

    /// <summary>
    /// Whether a tuple class has public data besides the fields of the tuple. Such a class is a POJO.
    ///
    /// <para>PORT NOTE: Java only considers public fields. In C#, properties are the usual way to
    /// declare public data.</para>
    /// </summary>
    private static bool HasAdditionalMember(Type tupleType, int arity)
    {
        return GetFields(tupleType).Count(IsPublicData) > arity;

        static bool IsPublicData(FieldInfo field) =>
            field.IsPublic
                || (PojoFieldUtils.GetProperty(field)?.GetAccessors() is [var accessor, ..]
                    // an override of Tuple.Arity can be an auto-implemented property, too
                    && accessor.GetBaseDefinition().DeclaringType != typeof(Tuple));
    }

    /// <summary>
    /// Checks that serializers can create objects of the type.
    ///
    /// <para>PORT NOTE: Java does not check this. Its serializers write such objects, and only fail
    /// when they read them.</para>
    /// </summary>
    private static void CheckForInstantiation(Position position)
    {
        Type t = position.Type;
        if (!t.IsClass || t.IsAbstract || t.GetConstructor(Type.EmptyTypes) == null)
        {
            throw position.CreateException(
                "The type has to be a class with a public parameterless constructor, and it must not be"
                    + " abstract.");
        }
    }

    // --------------------------------------------------------------------------------------------
    //  Create type information of POJOs
    // --------------------------------------------------------------------------------------------

    private static TypeInformation CreatePojoTypeInfo(Position position)
    {
        Type t = position.Type;
        if (FindPojoProblem(t) is { } problem)
        {
            throw position.CreateException("It cannot be used as a POJO, because " + problem);
        }
        if (t.IsAbstract)
        {
            Log.LogInformation(
                "{Type} is abstract or an interface, having a concrete type can increase performance.", t);
        }

        PojoField[] fields = GetFields(t)
            .Select(field => new PojoField(field, CreatePojoFieldTypeInfo(field, position)))
            .ToArray();
        return Instantiate(typeof(PojoTypeInfo<>).MakeGenericType(t), [fields]);
    }

    /// <summary>
    /// Returns why a class is not a POJO, or null if it is one.
    ///
    /// <para>PORT NOTE: a class with <c>readObject</c> or <c>writeObject</c> is not a POJO in Java.
    /// Their counterparts in .NET are obsolete, so the port does not look for them.</para>
    /// </summary>
    private static string? FindPojoProblem(Type t)
    {
        if (!t.IsPublic && !t.IsNestedPublic)
        {
            return "the class is not public.";
        }

        // PORT NOTE: Java also rejects an abstract class whose parameterless constructor is not public,
        // but that is the default in C#
        ConstructorInfo? constructor = PojoFieldUtils.GetConstructor(t);
        if (constructor is null && !t.IsAbstract)
        {
            return IsRecord(t)
                ? "it has no public constructor whose parameters are all properties of the record."
                : "it has no public parameterless constructor.";
        }

        FieldInfo[] fields = GetFields(t).ToArray();
        if (fields.Length == 0)
        {
            return "it has no fields or properties with data.";
        }
        if (fields.Except(GetAllDeclaredFields(t, ignoreDuplicates: true)).FirstOrDefault() is { } duplicate)
        {
            return CreateDuplicateFieldMessage(duplicate, t);
        }
        ParameterInfo[] parameters = constructor?.GetParameters() ?? [];
        return fields
            .Where(field => !Array.Exists(parameters, parameter => PojoFieldUtils.IsSetBy(field, parameter)))
            .Select(FindPojoFieldProblem)
            .FirstOrDefault(problem => problem != null);
    }

    /// <summary>Returns why a field is not a valid POJO field, or null if it is one.</summary>
    private static string? FindPojoFieldProblem(FieldInfo field)
    {
        if (field.IsPublic)
        {
            return null;
        }
        PropertyInfo? property = PojoFieldUtils.GetProperty(field);
        string? missing = property?.GetMethod is not { IsPublic: true } ? "getter"
            : property.SetMethod is not { IsPublic: true } ? "setter"
            : null;
        if (missing == null)
        {
            return null;
        }
        if (IsSystemType(field.DeclaringType!))
        {
            // for example a class that is derived from List<T>
            return $"its base class '{field.DeclaringType}' keeps data in private fields.";
        }
        return property == null
            ? $"its field '{field.Name}' is neither public nor that of a property. Exclude it with"
                + " [NonSerialized] if its value is not needed."
            : $"its property '{property.Name}' has no public {missing}. Exclude it with"
                + " [field: NonSerialized] if its value is not needed.";
    }

    private static TypeInformation CreatePojoFieldTypeInfo(FieldInfo field, Position pojo)
    {
        Position position = Position.OfField(field.FieldType, PojoFieldUtils.GetName(field), pojo);
        TypeInfoAttribute? attribute =
            PojoFieldUtils.GetProperty(field)?.GetCustomAttribute<TypeInfoAttribute>()
                ?? field.GetCustomAttribute<TypeInfoAttribute>();
        return attribute == null
            ? CreateTypeInfo(position)
            : CreateTypeInfoFromFactory(attribute.Value, position.Type, position);
    }

    /// <summary>
    /// Determine whether the given class is a record.
    /// </summary>
    /// <param name="type">class to check</param>
    /// <returns>True if the class is a record</returns>
    [PublicEvolving]
    public static bool IsRecord(Type type) =>
        type.IsClass && Array.Exists(type.GetMethods(), method => method.Name == "<Clone>$");

    /// <summary>
    /// Recursively determine all declared fields. This is required because
    /// <see cref="Type.GetFields()"/> is not returning the private fields of base classes. Static fields
    /// and those with <c>[NonSerialized]</c> are left out.
    ///
    /// <para>PORT NOTE: <c>[NonSerialized]</c> stands in for Java's <c>transient</c>. The name of a field
    /// that holds the value of a property is that of the property.</para>
    /// </summary>
    /// <param name="type">class to be analyzed</param>
    /// <param name="ignoreDuplicates">if true, in case of duplicate field names only the lowest one in a
    /// hierarchy will be returned; throws an exception otherwise</param>
    /// <returns>list of fields</returns>
    [PublicEvolving]
    public static List<FieldInfo> GetAllDeclaredFields(Type type, bool ignoreDuplicates)
    {
        var names = new HashSet<string>();
        var result = new List<FieldInfo>();
        foreach (FieldInfo field in GetFields(type))
        {
            if (names.Add(PojoFieldUtils.GetName(field)))
            {
                result.Add(field);
            }
            else if (!ignoreDuplicates)
            {
                throw new InvalidTypesException(CreateDuplicateFieldMessage(field, type));
            }
        }
        return result;
    }

    private static string CreateDuplicateFieldMessage(FieldInfo field, Type type) =>
        $"the field '{PojoFieldUtils.GetName(field)}' of {field.DeclaringType} is already contained in the"
            + $" hierarchy of {type}. Please use unique field names through your class hierarchy.";

    /// <summary>
    /// Returns the field with the given name, or null if there is none.
    /// </summary>
    /// <param name="type">class to be analyzed</param>
    /// <param name="name">name of the field or, if it holds the value of a property, of the
    /// property</param>
    [PublicEvolving]
    public static FieldInfo? GetDeclaredField(Type type, string name) =>
        GetAllDeclaredFields(type, ignoreDuplicates: true)
            .Find(field => PojoFieldUtils.GetName(field) == name);

    private static IEnumerable<FieldInfo> GetFields(Type type) =>
        GetTypeHierarchy(type)
            .SelectMany(declaringType => declaringType.GetFields(
                BindingFlags.Instance
                    | BindingFlags.Public
                    | BindingFlags.NonPublic
                    | BindingFlags.DeclaredOnly))
            .Where(field => !field.IsDefined(typeof(NonSerializedAttribute)));

    // --------------------------------------------------------------------------------------------
    //  Create type information with a factory
    // --------------------------------------------------------------------------------------------

    /// <summary>Returns the type itself or its closest base class that has its own type information, from a
    /// factory that is registered or specified with an attribute. Returns null if there is none.</summary>
    internal static Type? GetTypeWithFactory(Type type) =>
        GetTypeHierarchy(type).FirstOrDefault(definingType => GetTypeInfoFactory(definingType) is not null);

    /// <summary>Creates the type information with the closest factory in the hierarchy of the type.
    /// Returns null if there is none.</summary>
    private static TypeInformation? CreateTypeInfoFromFactory(Position position)
    {
        foreach (Type definingType in GetTypeHierarchy(position.Type))
        {
            if (GetTypeInfoFactory(definingType) is { } factory)
            {
                return CreateTypeInfoFromFactory(factory, definingType, position);
            }
        }
        return null;
    }

    private static TypeInformation CreateTypeInfoFromFactory(
        Type factory, Type definingType, Position position)
    {
        Dictionary<string, TypeInformation?> genericParameters =
            CreateGenericParameters(definingType, position, out InvalidTypesException? parameterProblem);
        try
        {
            return InstantiateFactory(factory, position).CreateTypeInfo(position.Type, genericParameters)
                ?? throw position.CreateException(
                    "TypeInfoFactory returned invalid TypeInformation 'null'.");
        }
        catch (InvalidTypesException e) when (parameterProblem is not null)
        {
            // the factory does not know why a parameter has no type information
            throw new InvalidTypesException(e.Message + " " + parameterProblem.Message, e);
        }
    }

    /// <summary>Returns the class of the type information factory for a type, either registered or
    /// specified with an attribute. Returns null if there is none.</summary>
    private static Type? GetTypeInfoFactory(Type t)
    {
        if (RegisteredTypeInfoFactories.TryGetValue(t, out Type? factory)
            || (t.IsGenericType
                && RegisteredTypeInfoFactories.TryGetValue(t.GetGenericTypeDefinition(), out factory)))
        {
            return factory;
        }
        return t.GetCustomAttribute<TypeInfoAttribute>()?.Value;
    }

    /// <summary>Returns T of the base class TypeInfoFactory&lt;T&gt;, or null if the class is not a
    /// factory.</summary>
    private static Type? GetTargetType(Type factory) =>
        GetTypeHierarchy(factory)
            .FirstOrDefault(
                type => type.IsGenericType && type.GetGenericTypeDefinition() == typeof(TypeInfoFactory<>))
            ?.GetGenericArguments()[0];

    private static TypeInfoFactory InstantiateFactory(Type factory, Position position)
    {
        Type targetType = GetTargetType(factory)
            ?? throw position.CreateException(
                "TypeInfo attribute does not specify a valid TypeInfoFactory.");
        var typeArguments =
            new Type?[factory.IsGenericTypeDefinition ? factory.GetGenericArguments().Length : 0];
        if (!Match(targetType, position.Type, typeArguments) || typeArguments.Contains(null))
        {
            throw position.CreateException(
                $"Its TypeInfoFactory '{factory}' creates type information for '{targetType}'.");
        }

        if (typeArguments.Length > 0)
        {
            try
            {
                factory = factory.MakeGenericType(typeArguments!);
            }
            catch (ArgumentException e)
            {
                // the type arguments violate a constraint
                throw position.CreateException(e.Message);
            }
        }
        return (TypeInfoFactory)Activator.CreateInstance(factory)!;
    }

    /// <summary>Checks if a type is equal to a pattern, such as <c>Option&lt;T&gt;</c> or
    /// <c>Option&lt;T[]&gt;</c>, for some type arguments, and determines them.</summary>
    private static bool Match(Type pattern, Type type, Type?[] typeArguments)
    {
        if (pattern.IsGenericParameter)
        {
            ref Type? typeArgument = ref typeArguments[pattern.GenericParameterPosition];
            typeArgument ??= type;
            return typeArgument == type;
        }
        if (pattern.IsArray && type.IsArray)
        {
            return pattern.GetArrayRank() == type.GetArrayRank()
                && Match(pattern.GetElementType()!, type.GetElementType()!, typeArguments);
        }
        return pattern == type
            || (pattern.IsGenericType
                && type.IsGenericType
                && pattern.GetGenericTypeDefinition() == type.GetGenericTypeDefinition()
                && pattern.GetGenericArguments()
                    .Zip(type.GetGenericArguments())
                    .All(pair => Match(pair.First, pair.Second, typeArguments)));
    }

    /// <summary>Creates the type information of the generic parameters of a type.</summary>
    /// <param name="definingType">The type.</param>
    /// <param name="position">The position of the type.</param>
    /// <param name="problem">Why the last parameter without type information does not have any, or null if
    /// all parameters have it.</param>
    private static Dictionary<string, TypeInformation?> CreateGenericParameters(
        Type definingType, Position position, out InvalidTypesException? problem)
    {
        problem = null;
        var genericParameters = new Dictionary<string, TypeInformation?>();
        if (definingType.IsGenericType)
        {
            Type[] parameters = definingType.GetGenericTypeDefinition().GetGenericArguments();
            foreach ((Type parameter, Type argument) in parameters.Zip(definingType.GetGenericArguments()))
            {
                TypeInformation? typeInfo;
                try
                {
                    typeInfo = CreateTypeInfo(new Position(argument, parameter.Name, position));
                }
                catch (InvalidTypesException e)
                {
                    // the factory decides whether it needs this type information
                    typeInfo = null;
                    problem = e;
                }
                genericParameters[parameter.Name] = typeInfo;
            }
        }
        return genericParameters;
    }

    // --------------------------------------------------------------------------------------------

    /// <summary>Returns a type and its base classes, except for <c>object</c>.</summary>
    private static IEnumerable<Type> GetTypeHierarchy(Type t)
    {
        for (Type? type = t; type != null && type != typeof(object); type = type.BaseType)
        {
            yield return type;
        }
    }

    /// <summary>A type to create type information for, and its position in the type that type
    /// information was requested for.</summary>
    /// <param name="Type">The type.</param>
    /// <param name="Name">The name of the field or generic parameter that has this type. An element of an
    /// array or a collection has no name.</param>
    /// <param name="Parent">The type with this field, generic parameter or element, or null for the
    /// requested type.</param>
    private sealed record Position(Type Type, string Name = "", Position? Parent = null)
    {
        /// <summary>How often a class can contain itself with larger type arguments than before.</summary>
        private const int MaxGrowth = 5;

        /// <summary>The position of a field. If its type is <c>int?</c>, it has the type information of
        /// <c>int</c>, as Java's <c>Integer</c>, which can be null.</summary>
        public static Position OfField(Type type, string name, Position parent) =>
            new(Nullable.GetUnderlyingType(type) ?? type, name, parent);

        /// <summary>The position of the elements of an array or a collection.</summary>
        public static Position OfElement(Type type, Position parent) => new(type, "", parent);

        public bool IsNestedInSameType => Ancestors.Any(ancestor => ancestor.Type == Type);

        /// <summary>Whether the type information would never end, for example for a class
        /// <c>Growing&lt;T&gt;</c> with a field of type <c>Growing&lt;Tuple1&lt;T&gt;&gt;</c>.</summary>
        public bool IsGrowing =>
            Type.IsGenericType && Ancestors.Count(ancestor => IsGrownFrom(ancestor.Type)) > MaxGrowth;

        private bool IsGrownFrom(Type type) =>
            type.IsGenericType
                && type.GetGenericTypeDefinition() == Type.GetGenericTypeDefinition()
                && GetSize(type) < GetSize(Type);

        /// <summary>The number of types that a type is composed of.</summary>
        private static int GetSize(Type type) =>
            1 + (type.IsArray ? GetSize(type.GetElementType()!) : type.GetGenericArguments().Sum(GetSize));

        private IEnumerable<Position> Ancestors
        {
            get
            {
                for (Position? ancestor = Parent; ancestor != null; ancestor = ancestor.Parent)
                {
                    yield return ancestor;
                }
            }
        }

        public InvalidTypesException CreateException(string reason)
        {
            string field = "";
            if (Parent != null)
            {
                IEnumerable<string> names =
                    Ancestors.SkipLast(1).Reverse().Append(this).Select(position => position.Name);
                string path = string.Join(".", names.Where(name => name != ""));
                field = (path == "" ? "" : $" of field {path}") + $" in '{Ancestors.Last().Type}'";
            }
            return new InvalidTypesException(
                $"Cannot create type information for type '{Type}'{field}: {reason}");
        }
    }
}
