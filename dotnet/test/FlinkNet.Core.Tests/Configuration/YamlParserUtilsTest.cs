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

using System.Globalization;
using System.Numerics;
using System.Text;
using FlinkNet.Configuration;
using FlinkNet.Tests.TestUtils.Logging;
using Microsoft.Extensions.Logging;
using Xunit;
using YamlDotNet.Core;

namespace FlinkNet.Tests.Configuration;

/// <summary>Tests for <see cref="YamlParserUtils"/>.</summary>
public class YamlParserUtilsTest : IDisposable
{
    private readonly string _tmpDir = Directory.CreateTempSubdirectory("flinknet-yaml-test").FullName;

    public void Dispose() => Directory.Delete(_tmpDir, recursive: true);

    /// <summary>
    /// Like snakeyaml-engine's single-document load, which Flink uses, a stream with a second
    /// document (even an empty one after a trailing <c>---</c>) is rejected instead of silently
    /// dropping it; document markers around a single document are fine (outcomes verified with
    /// snakeyaml-engine 2.6).
    /// </summary>
    [Fact]
    public void TestRejectsMultipleDocuments()
    {
        string confFile = Path.Combine(_tmpDir, "multi.yaml");
        File.WriteAllText(confFile, "a: 1\n---\nb: 2\n");
        Assert.Throws<YamlException>(() => YamlParserUtils.LoadYamlFile(confFile));

        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<object>("a: 1\n---\nb: 2\n"));
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<object>("a: 1\n---\n"));
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<object>("a: 1\n...\n---\nb: 2\n"));

        var single = new Dictionary<object, object?> { { "a", 1 } };
        Assert.Equal(single, YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("---\na: 1\n"));
        Assert.Equal(single, YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("a: 1\n...\n"));
        Assert.Null(YamlParserUtils.ConvertToObject<object>("---\n"));
        Assert.Null(YamlParserUtils.ConvertToObject<object>(string.Empty));
    }

    /// <summary>
    /// A recursive alias (<c>a: &amp;a [*a]</c>) is rejected with a YamlException instead of
    /// recursing until the stack overflows, while an alias that is merely shared still loads
    /// (see the PORT NOTE on NodeToObject).
    /// </summary>
    [Fact]
    public void TestRejectsRecursiveAliases()
    {
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<object>("a: &a [*a]"));
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<object>("a: &a {b: *a}"));
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<object>("a: &x [1, [2, *x]]"));

        string confFile = Path.Combine(_tmpDir, "recursive.yaml");
        File.WriteAllText(confFile, "a: &a [*a]\n");
        Assert.Throws<YamlException>(() => YamlParserUtils.LoadYamlFile(confFile));

        var shared = YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("a: &x [1]\nb: *x\nc: [*x, *x]")!;
        Assert.Equal(new List<object?> { 1 }, shared["a"]);
        Assert.Equal(new List<object?> { 1 }, shared["b"]);
        Assert.Equal(2, ((List<object?>)shared["c"]!).Count);
    }

    /// <summary>
    /// A self-referencing collection used as a mapping key is rejected with a YamlException.
    /// YamlDotNet before 18.1.2 overflowed the stack while hashing such a key inside
    /// <c>YamlStream.Load</c> (CVE-2026-142212), before the alias check on the loaded nodes could
    /// reject it, and a stack overflow terminates the process.
    /// </summary>
    [Theory]
    [InlineData("? &a [*a]\n: 1\n")]
    [InlineData("? &a {b: *a}\n: 1\n")]
    [InlineData("? &a [*a]\n: 1\n? &b [*b]\n: 2\n")]
    [InlineData("x: {? &a [1, *a] : v}\n")]
    public void TestRejectsRecursiveMappingKeys(string yaml)
    {
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<object>(yaml));
    }

    [Fact]
    public void TestLoadYamlFile()
    {
        string confFile = Path.Combine(_tmpDir, "test.yaml");
        File.WriteAllLines(
            confFile,
            [
                "key1: value1",
                "key2: ",
                "  subKey1: value2",
                "key3: [a, b, c]",
                "key4: {k1: v1, k2: v2, k3: v3}",
                "key5: '*'",
                "key6: true",
                "key7: 'true'",
            ]);

        IDictionary<string, object?> yamlData = YamlParserUtils.LoadYamlFile(confFile);
        Assert.NotNull(yamlData);
        Assert.Equal("value1", yamlData["key1"]);
        Assert.Equal("value2", ((Dictionary<object, object?>)yamlData["key2"]!)["subKey1"]);
        Assert.Equal(new List<object?> { "a", "b", "c" }, yamlData["key3"]);

        var map = new Dictionary<object, object?> { { "k1", "v1" }, { "k2", "v2" }, { "k3", "v3" } };
        Assert.Equal(map, yamlData["key4"]);
        Assert.Equal("*", yamlData["key5"]);
        Assert.Equal(true, yamlData["key6"]);
        Assert.Equal("true", yamlData["key7"]);
    }

    /// <summary>
    /// Tests to avoid potential unexpected behavior changes for FLINK configuration due to
    /// differences between YAML 1.2 and its predecessor YAML 1.1, based on the YAML Changes page
    /// https://yaml.org/spec/1.2.2/ext/changes.
    /// </summary>
    [Fact]
    public void TestYaml12Features()
    {
        // In YAML 1.2, only true and false strings are parsed as booleans (including True and
        // TRUE); y, yes, on, and their negative counterparts are parsed as strings.
        const string booleanRepresentation = "key1: Yes\nkey2: y\nkey3: on";
        var parsedBooleans =
            YamlParserUtils.ConvertToObject<Dictionary<object, object?>>(booleanRepresentation)!;
        Assert.Equal("Yes", parsedBooleans["key1"]); // Boolean#True in YAML 1.1
        Assert.Equal("y", parsedBooleans["key2"]); // Boolean#True in YAML 1.1
        Assert.Equal("on", parsedBooleans["key3"]); // Boolean#True in YAML 1.1

        // In YAML 1.2, underlines '_' cannot be used within numerical values.
        var underlineInNumber =
            YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("key1: 1_000")!;
        Assert.Equal("1_000", underlineInNumber["key1"]); // number 1000 in YAML 1.1

        // In YAML 1.2, octal values need a 0o prefix; e.g. 010 is now parsed with the value 10
        // rather than 8.
        var octalNumber1 = YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("octal: 010")!;
        Assert.Equal(10, octalNumber1["octal"]); // number 8 in YAML 1.1
        var octalNumber2 = YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("octal: 0o10")!;
        Assert.Equal(8, octalNumber2["octal"]);

        // In YAML 1.2, the binary and sexagesimal integer formats have been dropped.
        var binaryNumber =
            YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("binary: 0b101")!;
        Assert.Equal("0b101", binaryNumber["binary"]); // number 5 in YAML 1.1
        var sexagesimalNumber =
            YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("sexagesimal: 1:00")!;
        Assert.Equal("1:00", sexagesimalNumber["sexagesimal"]); // number 60 in YAML 1.1

        // In YAML 1.2, the !!pairs, !!omap, !!set, !!timestamp and !!binary types are dropped.
        const string timestamp = "!!timestamp 2001-12-15T02:59:43.1Z";
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<object>(timestamp));
    }

    /// <summary>
    /// U+0085, U+2028 and U+2029 are ordinary characters in YAML 1.2. They ended a line in YAML
    /// 1.1 and still do in YamlDotNet, so that a file with one of them could not be loaded or a
    /// value changed (outcomes verified with snakeyaml-engine 2.6, except where noted).
    /// </summary>
    [Theory]
    [InlineData(0x85)]
    [InlineData(0x2028)]
    [InlineData(0x2029)]
    public void TestLineBreaksOfYaml11AreOrdinaryCharacters(int lineBreak)
    {
        char c = (char)lineBreak;

        AssertValue($"x{c}y", $"a: x{c}y");
        AssertValue($"x{c}", $"a: x{c}");
        AssertValue($"x{c}y", $"a: 'x{c}y'");
        AssertValue($"x{c}y", $"a: \"x{c}y\"");
        AssertValue($"x{c}y\n", $"a: |\n  x{c}y\n");
        AssertValue($"x{c}y z", $"a: x{c}y\n  z\n");
        AssertValue(new List<object?> { $"x{c}y", "z" }, $"a: [x{c}y, z]");
        AssertValue(new Dictionary<object, object?> { { $"x{c}y", 1 } }, $"a:\n  x{c}y: 1\n");
        AssertValue($"x{c}y", $"b: &anchor x{c}y\na: *anchor");

        // in comments
        AssertValue(1, $"# x{c}y\na: 1");
        AssertValue(1, $"a: 1 # x {c} y");
        AssertValue(1, $"a: 1\n# x{c}y");

        // skipped at the start of a plain scalar
        AssertValue(4, $"a: {c}4");
        AssertValue(null, $"a: {c}");

        // next to characters that the parser could mistake for them, as they are and escaped
        AssertValue($"\ue000{c}\ue001\ue002{c}", $"a: \ue000{c}\ue001\ue002{c}");
        AssertValue($"\ue000{c}\ue001\ue002", $"a: \"\\uE000{c}\\ue001\\U0000E002\"");
        AssertValue("\ue000\ue001\ue002", "a: \"\\uE000\\ue001\\U0000e002\"");

        // a long value that contains the codes of all private-use characters, but none of them
        string codes = string.Concat(Enumerable.Range(0xE000, 0x1900).Select(code => $"{code:x4}"));
        AssertValue($"{codes}{c}{codes}", $"a: {codes}{c}{codes}");

        // kept after a space, where Java changes the text (see the PORT NOTE of Yaml12Parser)
        AssertValue($"x {c} y", $"a: x {c} y");
        AssertValue($"x {c} y", $"a: 'x {c} y'");

        string confFile = Path.Combine(_tmpDir, "line-breaks.yaml");
        File.WriteAllText(confFile, $"# pasted{c}comment\r\na: x{c}y\r\n");
        Assert.Equal($"x{c}y", YamlParserUtils.LoadYamlFile(confFile)["a"]);

        // they do not count as lines in the position of an error either
        var duplicateKey = Assert.Throws<YamlException>(
            () => YamlParserUtils.ConvertToObject<object>($"# x{c}y\na: 1\na: 2\n"));
        Assert.Equal(3, duplicateKey.Start.Line);

        static void AssertValue(object? expected, string yaml) =>
            Assert.Equal(expected, YamlParserUtils.ConvertToObject<Dictionary<object, object?>>(yaml)!["a"]);
    }

    [Fact]
    public void TestStandInsForLineBreaksOfYaml11()
    {
        const string three = "a\u2029b\u0085c\u2028";
        Assert.Equal(three, YamlParserUtils.ConvertToObject<string>(three));

        string all = string.Concat(Enumerable.Range(0xE000, 0x1900).Select(c => (char)c));
        Assert.Equal(all, YamlParserUtils.ConvertToObject<string>(all));

        // no character is left that the parser could use as a stand-in
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<string>(all + '\u2028'));
    }

    /// <summary>
    /// Java rejects a file with bytes that are not valid UTF-8. The port must not replace them
    /// silently either, because that changes the value.
    /// </summary>
    [Fact]
    public void TestLoadYamlFileChecksEncoding()
    {
        string confFile = Path.Combine(_tmpDir, "encoding.yaml");
        const string yaml = "a: gr\u00fcn\n";

        // UTF-8 with and without a byte order mark, and UTF-16, which needs one
        foreach (Encoding encoding in
            new[] { new UTF8Encoding(false), Encoding.UTF8, Encoding.Unicode, Encoding.BigEndianUnicode })
        {
            File.WriteAllText(confFile, yaml, encoding);
            Assert.Equal("gr\u00fcn", YamlParserUtils.LoadYamlFile(confFile)["a"]);
        }

        byte[] latin1 = Encoding.Latin1.GetBytes(yaml);
        File.WriteAllBytes(confFile, latin1);
        Assert.Throws<YamlException>(() => YamlParserUtils.LoadYamlFile(confFile));

        File.WriteAllBytes(confFile, [.. Encoding.UTF8.GetPreamble(), .. latin1]);
        Assert.Throws<YamlException>(() => YamlParserUtils.LoadYamlFile(confFile));
    }

    [Fact]
    public void TestLoadEmptyYamlFile()
    {
        string confFile = Path.Combine(_tmpDir, "test.yaml");
        File.WriteAllText(confFile, "");

        Assert.Empty(YamlParserUtils.LoadYamlFile(confFile));
    }

    [Fact]
    public void TestLoadYamlFileInvalidYamlSyntaxException()
    {
        string confFile = Path.Combine(_tmpDir, "invalid.yaml");
        File.WriteAllLines(confFile, ["key: value: secret"]);

        Exception e = Assert.ThrowsAny<Exception>(() => YamlParserUtils.LoadYamlFile(confFile));
        Assert.DoesNotContain("secret", e.ToString());
    }

    [Fact]
    public void TestLoadYamlFileDuplicateKeyException()
    {
        string confFile = Path.Combine(_tmpDir, "invalid.yaml");
        File.WriteAllLines(confFile, ["key: secret1", "key: secret2"]);

        Exception e = Assert.ThrowsAny<Exception>(() => YamlParserUtils.LoadYamlFile(confFile));
        Assert.DoesNotContain("secret1", e.ToString());
        Assert.DoesNotContain("secret2", e.ToString());
    }

    [Fact]
    public void TestToYamlString()
    {
        Assert.Equal(TestEnum.ENUM.ToString(), YamlParserUtils.ToYamlString(TestEnum.ENUM));

        object o1 = 123;
        Assert.Equal("123", YamlParserUtils.ToYamlString(o1));

        object o2 = true;
        Assert.Equal("true", YamlParserUtils.ToYamlString(o2));

        // the following values should be escaped
        object o3 = new List<string> { "*", "123", "true" };
        Assert.Equal("['*', '123', 'true']", YamlParserUtils.ToYamlString(o3));
    }

    [Fact]
    public void TestBinary()
    {
        byte[] bytes = [0, 255];
        Assert.Equal("!!binary \"AP8=\"", YamlParserUtils.ToYamlString(bytes));
        Assert.Equal("!!binary \"\"", YamlParserUtils.ToYamlString(Array.Empty<byte>()));
        Assert.Equal(
            "[!!binary \"AP8=\", {k: !!binary \"AP8=\"}]",
            YamlParserUtils.ToYamlString(
                new List<object> { bytes, new Dictionary<string, object> { ["k"] = bytes } }));

        // the last one is what Java writes
        foreach (string yaml in new[] { "!!binary AP8=", "!!binary \"A P8=\"", "!!binary |-\n  AP8=" })
        {
            Assert.Equal(bytes, YamlParserUtils.ConvertToObject<byte[]>(yaml));
        }
        Assert.Equal([], YamlParserUtils.ConvertToObject<byte[]>("!!binary"));
        Assert.Throws<YamlException>(() => YamlParserUtils.ConvertToObject<byte[]>("!!binary xx!"));
    }

    /// <summary>SnakeYAML represents doubles and floats with Java's Double/Float.toString and
    /// the YAML special values .nan, .inf and -.inf (outputs verified with snakeyaml-engine 2.6
    /// and Flink's dumper settings).</summary>
    [Fact]
    public void TestToYamlStringPrintsFloatingPointLikeSnakeYaml()
    {
        Assert.Equal("1.0", YamlParserUtils.ToYamlString(1.0));
        Assert.Equal("1.0E10", YamlParserUtils.ToYamlString(1e10));
        Assert.Equal("1.5E-5", YamlParserUtils.ToYamlString(1.5e-5));
        Assert.Equal("0.30000000000000004", YamlParserUtils.ToYamlString(0.1 + 0.2));
        Assert.Equal("-0.0", YamlParserUtils.ToYamlString(-0.0));
        Assert.Equal(".nan", YamlParserUtils.ToYamlString(double.NaN));
        Assert.Equal(".inf", YamlParserUtils.ToYamlString(double.PositiveInfinity));
        Assert.Equal("-.inf", YamlParserUtils.ToYamlString(double.NegativeInfinity));
        Assert.Equal("1.0", YamlParserUtils.ToYamlString(1.0f));
        Assert.Equal("0.1", YamlParserUtils.ToYamlString(0.1f));
        Assert.Equal(".nan", YamlParserUtils.ToYamlString(float.NaN));
        Assert.Equal("[1.0, 2.5]", YamlParserUtils.ToYamlString(new List<double> { 1.0, 2.5 }));
        Assert.Equal(
            "{a: 1.0E20}",
            YamlParserUtils.ToYamlString(new Dictionary<string, object> { { "a", 1e20 } }));

        // the special values reload as the same doubles
        Assert.True(double.IsNaN(YamlParserUtils.ConvertToObject<double>(".nan")));
        Assert.Equal(double.NegativeInfinity, YamlParserUtils.ConvertToObject<double>("-.inf"));
    }

    /// <summary>Empty collections have no block representation — a bare "key:" reloads as
    /// null — so the block dumper must emit the flow forms <c>[]</c> and <c>{}</c>.</summary>
    [Fact]
    public void TestDumpYamlEmitsEmptyCollectionsExplicitly()
    {
        var flat = new Dictionary<string, object>
        {
            { "a.list", new List<string>() },
            { "a.map", new Dictionary<string, string>() },
            { "a.scalar", "v" },
        };

        IList<string> lines = YamlParserUtils.ConvertAndDumpYamlFromFlatMap(flat);
        Assert.Contains("  list: []", lines);
        Assert.Contains("  map: {}", lines);

        var reloaded = YamlParserUtils.ConvertToObject<Dictionary<object, object?>>(
            string.Join("\n", lines));
        Assert.NotNull(reloaded);
        var nested = Assert.IsAssignableFrom<System.Collections.IDictionary>(reloaded["a"]);
        Assert.Empty(Assert.IsAssignableFrom<System.Collections.IEnumerable>(nested["list"]));
        Assert.Empty(Assert.IsAssignableFrom<System.Collections.IDictionary>(nested["map"]));
    }

    /// <summary>An empty map inside a list has no block lines to share the list dash with; it
    /// is dumped as <c>- {}</c> (as SnakeYAML does) instead of crashing.</summary>
    [Fact]
    public void TestDumpYamlEmitsEmptyMapListItems()
    {
        var flat = new Dictionary<string, object>
        {
            {
                "a.list",
                new List<object>
                {
                    new Dictionary<string, object?>(),
                    new Dictionary<string, object?> { { "k", "v" } },
                }
            },
        };

        IList<string> lines = YamlParserUtils.ConvertAndDumpYamlFromFlatMap(flat);
        Assert.Equal(new[] { "a:", "  list:", "  - {}", "  - k: v" }, lines);

        var reloaded = YamlParserUtils.ConvertToObject<Dictionary<object, object?>>(
            string.Join("\n", lines));
        var nested = Assert.IsAssignableFrom<System.Collections.IDictionary>(reloaded!["a"]);
        var items = Assert.IsAssignableFrom<System.Collections.IList>(nested["list"]);
        Assert.Empty(Assert.IsAssignableFrom<System.Collections.IDictionary>(items[0]));
        Assert.Single(Assert.IsAssignableFrom<System.Collections.IDictionary>(items[1]));
    }

    /// <summary>A key with a value that is also a prefix of another key cannot be nested; the
    /// dump must fail in both insertion orders rather than silently drop one entry (see the
    /// PORT NOTE: Java drops or throws depending on the order).</summary>
    [Fact]
    public void TestDumpYamlRejectsPrefixCollisions()
    {
        Assert.Throws<ArgumentException>(() => YamlParserUtils.ConvertAndDumpYamlFromFlatMap(
            new Dictionary<string, object> { { "a", 1 }, { "a.b", 2 } }));
        Assert.Throws<ArgumentException>(() => YamlParserUtils.ConvertAndDumpYamlFromFlatMap(
            new Dictionary<string, object> { { "a.b", 2 }, { "a", 1 } }));

        // a map-typed configuration value is data, not a node: neither merged into nor mutated
        var mapValue = new Dictionary<string, object?> { { "x", 1 } };
        Assert.Throws<ArgumentException>(() => YamlParserUtils.ConvertAndDumpYamlFromFlatMap(
            new Dictionary<string, object> { { "a", mapValue }, { "a.b", 2 } }));
        Assert.Equal(new[] { "x" }, mapValue.Keys);

        // siblings under a shared prefix remain fine
        Assert.Equal(
            new[] { "a:", "  b: 1", "  c: 2" },
            YamlParserUtils.ConvertAndDumpYamlFromFlatMap(
                new Dictionary<string, object> { { "a.b", 1 }, { "a.c", 2 } }));
    }

    /// <summary>Flow indicators terminate plain scalars inside flow collections, so list and
    /// map elements containing them must be quoted to survive a round-trip.</summary>
    [Fact]
    public void TestToYamlStringQuotesFlowIndicatorsInsideCollections()
    {
        object list = new List<string> { "a,b", "c" };
        string dumped = YamlParserUtils.ToYamlString(list);
        Assert.Equal("['a,b', c]", dumped);

        List<object?>? parsed = YamlParserUtils.ConvertToObject<List<object?>>(dumped);
        Assert.NotNull(parsed);
        Assert.Equal(new List<object?> { "a,b", "c" }, parsed);

        object map = new Dictionary<string, string> { { "k", "v1,v2" } };
        Assert.Equal("{k: 'v1,v2'}", YamlParserUtils.ToYamlString(map));

        // a comma in a plain top-level scalar needs no quotes (block context)
        Assert.Equal("a,b", YamlParserUtils.ToYamlString("a,b"));
    }

    /// <summary>Integer scalars beyond long resolve to exact BigIntegers and dump back
    /// unquoted, as in snakeyaml-engine; hex and octal scalars are unsigned magnitudes, so a set
    /// 64th bit does not wrap to a negative long (outcomes verified on a JDK).</summary>
    [Fact]
    public void TestLargeIntegersResolveToExactBigIntegers()
    {
        Assert.Equal(long.MaxValue, YamlParserUtils.ConvertToObject<object>("9223372036854775807"));
        Assert.Equal(long.MaxValue, YamlParserUtils.ConvertToObject<object>("0x7fffffffffffffff"));
        Assert.Equal(2147483648L, YamlParserUtils.ConvertToObject<object>("0x80000000"));
        Assert.Equal(long.MaxValue, YamlParserUtils.ConvertToObject<object>("0o777777777777777777777"));

        BigInteger twoTo64Minus1 = BigInteger.Parse("18446744073709551615", CultureInfo.InvariantCulture);
        Assert.Equal(twoTo64Minus1, YamlParserUtils.ConvertToObject<object>("18446744073709551615"));
        Assert.Equal(
            BigInteger.Parse("-9223372036854775809", CultureInfo.InvariantCulture),
            YamlParserUtils.ConvertToObject<object>("-9223372036854775809"));
        Assert.Equal(twoTo64Minus1, YamlParserUtils.ConvertToObject<object>("0xffffffffffffffff"));
        Assert.Equal(
            new BigInteger(9223372036854775808UL),
            YamlParserUtils.ConvertToObject<object>("0x8000000000000000"));
        Assert.Equal(twoTo64Minus1, YamlParserUtils.ConvertToObject<object>("0o1777777777777777777777"));

        var map = YamlParserUtils.ConvertToObject<Dictionary<object, object?>>("key: 0xFFFFFFFFFFFFFFFFFF")!;
        Assert.Equal(BigInteger.Parse("4722366482869645213695", CultureInfo.InvariantCulture), map["key"]);
        Assert.Equal("4722366482869645213695", YamlParserUtils.ToYamlString(map["key"]));
    }

    [Fact]
    public void TestConvertToObject()
    {
        const string s1 = "test";
        Assert.Equal(s1, YamlParserUtils.ConvertToObject<string>(s1));

        const string s2 = "true";
        Assert.True(YamlParserUtils.ConvertToObject<bool>(s2));

        const string s3 = "[a, b, c]";
        Assert.Equal(
            new List<object?> { "a", "b", "c" },
            YamlParserUtils.ConvertToObject<List<object?>>(s3));

        const string s4 = "{k1: v1, k2: v2}";
        var map = new Dictionary<object, object?> { { "k1", "v1" }, { "k2", "v2" } };
        Assert.Equal(map, YamlParserUtils.ConvertToObject<Dictionary<object, object?>>(s4));

        Assert.Throws<ArgumentNullException>(() => YamlParserUtils.ConvertToObject<object>(null!));
    }

    [Fact]
    public void TestDumpNestedYamlFromFlatMap()
    {
        var flattenMap = new Dictionary<string, object>
        {
            { "string", "stringValue" },
            { "integer", 42 },
            { "double", 3.14 },
            { "boolean", true },
            { "enum", TestEnum.ENUM },
            { "list1", new List<string> { "item1", "item2", "item3" } },
            { "list2", "{item1, item2, item3}" },
            { "map1", new Dictionary<string, string> { { "k1", "v1" } } },
            { "map2", "{k2: v2}" },
            {
                "listMap1",
                new List<Dictionary<string, string>>
                {
                    new() { { "k3", "v3" } },
                    new() { { "k4", "v4" } },
                }
            },
            { "listMap2", "[{k5: v5}, {k6: v6}]" },
            { "nested.key1.subKey1", "value1" },
            { "nested.key2.subKey1", "value2" },
            { "nested.key3", "value3" },
            { "escaped1", "*" },
            { "escaped2", "1" },
            { "escaped3", "true" },
        };

        IList<string> values = YamlParserUtils.ConvertAndDumpYamlFromFlatMap(flattenMap);

        var expected = new[]
        {
            "string: stringValue",
            "integer: 42",
            "double: 3.14",
            "boolean: true",
            "enum: ENUM",
            "list1:",
            "- item1",
            "- item2",
            "- item3",
            "list2: '{item1, item2, item3}'",
            "map1:",
            "  k1: v1",
            "map2: '{k2: v2}'",
            "listMap1:",
            "- k3: v3",
            "- k4: v4",
            "listMap2: '[{k5: v5}, {k6: v6}]'",
            "nested:",
            "  key1:",
            "    subKey1: value1",
            "  key2:",
            "    subKey1: value2",
            "  key3: value3",
            "escaped1: '*'",
            "escaped2: '1'",
            "escaped3: 'true'",
        };
        Assert.Equal(expected.Order(), values.Order());
    }

    /// <summary>Which strings need quotes, as decided by Java's <c>toYAMLString</c>: at the top
    /// level, and as an element of a list.</summary>
    [Theory]
    [InlineData("-1 ms", "-1 ms", "-1 ms")]
    [InlineData("-Dkey=value", "-Dkey=value", "-Dkey=value")]
    [InlineData("- a", "'- a'", "'- a'")]
    [InlineData("-", "'-'", "'-'")]
    [InlineData("?a", "?a", "'?a'")]
    [InlineData("a?b", "a?b", "'a?b'")]
    [InlineData("? a", "'? a'", "'? a'")]
    [InlineData(":a", ":a", "':a'")]
    [InlineData("a: b", "'a: b'", "'a: b'")]
    [InlineData("a:", "'a:'", "'a:'")]
    [InlineData("hdfs://nn:8020/dir", "hdfs://nn:8020/dir", "'hdfs://nn:8020/dir'")]
    [InlineData("a,b", "a,b", "'a,b'")]
    [InlineData("a #b", "'a #b'", "'a #b'")]
    [InlineData("a#b", "a#b", "a#b")]
    [InlineData("---", "'---'", "'---'")]
    [InlineData("...", "'...'", "'...'")]
    [InlineData("it's", "it's", "it's")]
    [InlineData("'q'", "'''q'''", "'''q'''")]
    [InlineData(" a", "' a'", "' a'")]
    [InlineData("true", "'true'", "'true'")]
    [InlineData("0x1F", "'0x1F'", "'0x1F'")]
    [InlineData("1_000", "1_000", "1_000")]
    [InlineData("a\tb", "\"a\\tb\"", "\"a\\tb\"")]
    [InlineData("C:\\dir\u0001", "\"C:\\\\dir\\x01\"", "\"C:\\\\dir\\x01\"")]
    [InlineData("\u4e2d \ud83d\ude00", "\u4e2d \ud83d\ude00", "\u4e2d \ud83d\ude00")]
    public void TestQuotingOfStrings(string value, string expected, string expectedInList)
    {
        Assert.Equal(expected, YamlParserUtils.ToYamlString(value));
        Assert.Equal("[" + expectedInList + "]", YamlParserUtils.ToYamlString(new List<string> { value }));
    }

    /// <summary>Every string is read back as it was, wherever it stands. Covers all strings of up
    /// to three of the characters that have a meaning in YAML.</summary>
    [Fact]
    public void TestStringsAreReadBackUnchanged()
    {
        string[] symbols =
        [
            "a", "1", " ", "-", "?", ":", ",", "[", "]", "{", "}", "#", "&", "*", "!", "|", ">", "'", "\"",
            "%", "@", "`", "\\", ".", "~", "\t", "\n", "\r", "\u0085", "\u00a0", "\u2028", "\u2029",
        ];
        IEnumerable<string> two = symbols.SelectMany(_ => symbols, (a, b) => a + b);
        IEnumerable<string> three = two.SelectMany(_ => symbols, (ab, c) => ab + c);

        var failures = new List<string>();
        foreach (string value in symbols.Concat(two).Concat(three).Prepend(""))
        {
            var map = new Dictionary<string, object> { ["k"] = value, ["l"] = new List<string> { value, "z" } };
            string block = string.Join("\n", YamlParserUtils.ConvertAndDumpYamlFromFlatMap(map));
            foreach (string yaml in new[] { YamlParserUtils.ToYamlString(map), block })
            {
                var read = YamlParserUtils.ConvertToObject<IDictionary<object, object?>>(yaml)!;
                if (!value.Equals(read["k"]) || !value.Equals(((IList<object?>)read["l"]!)[0]))
                {
                    failures.Add(yaml);
                }
            }
            if (YamlParserUtils.ConvertToObject<object>(YamlParserUtils.ToYamlString(value)) as string != value)
            {
                failures.Add(YamlParserUtils.ToYamlString(value));
            }
        }
        Assert.Empty(failures);
    }

    /// <summary>There is no Java counterpart.</summary>
    [Fact]
    public void TestLogMessages()
    {
        string file = Path.Combine(_tmpDir, "config.yaml");
        using var logged = new LoggerAuditing(typeof(YamlParserUtils), LogLevel.Trace);

        Exception missing = Assert.Throws<FileNotFoundException>(() => YamlParserUtils.LoadYamlFile(file));
        AssertLogged("Failed to find YAML file", missing);
        Exception missingDirectory = Assert.Throws<DirectoryNotFoundException>(
            () => YamlParserUtils.LoadYamlFile(Path.Combine(_tmpDir, "missing", "config.yaml")));
        AssertLogged("Failed to find YAML file", missingDirectory);
        File.WriteAllText(file, "a: b: c");
        Exception invalid = Assert.ThrowsAny<YamlException>(() => YamlParserUtils.LoadYamlFile(file));
        AssertLogged("Failed to parse YAML configuration", invalid);

        void AssertLogged(string message, Exception exception)
        {
            LogEvent logEvent = Assert.Single(
                logged.Events, logEvent => ReferenceEquals(logEvent.Exception, exception));
            Assert.Equal((LogLevel.Error, message), (logEvent.Level, logEvent.Message));
        }
    }

    /// <summary>The exceptions of invalid files are logged, so they must not contain secrets.</summary>
    [Theory]
    [InlineData("bool", "boolean")]
    [InlineData("int", "integer")]
    [InlineData("float", "float")]
    [InlineData("binary", "binary")]
    public void TestExceptionsDoNotContainValues(string tag, string name)
    {
        string file = Path.Combine(_tmpDir, "config.yaml");
        File.WriteAllText(file, "a: 1\npassword: !!" + tag + " hunter2-");

        var e = Assert.ThrowsAny<YamlException>(() => YamlParserUtils.LoadYamlFile(file));

        Assert.Contains("Invalid " + name + " scalar", e.Message);
        Assert.DoesNotContain("hunter2", e.ToString());
    }

    private enum TestEnum
    {
        ENUM,
    }
}
