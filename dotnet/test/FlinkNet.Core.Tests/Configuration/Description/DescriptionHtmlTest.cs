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

using FlinkNet.Configuration.Description;
using Xunit;
using static FlinkNet.Configuration.Description.LinkElement;
using static FlinkNet.Configuration.Description.TextElement;
using DescriptionDoc = FlinkNet.Configuration.Description.Description;

namespace FlinkNet.Tests.Configuration.Description;

/// <summary>Tests for <see cref="DescriptionDoc"/> and formatting with <see cref="HtmlFormatter"/>.</summary>
public class DescriptionHtmlTest
{
    [Fact]
    public void TestDescriptionWithLink()
    {
        DescriptionDoc description =
            DescriptionDoc.Builder()
                .Text("This is a text with a link %s", Link("https://somepage", "to here"))
                .Build();

        Assert.Equal(
            "This is a text with a link <a href=\"https://somepage\">to here</a>",
            new HtmlFormatter().Format(description));
    }

    [Fact]
    public void TestDescriptionWithCode()
    {
        DescriptionDoc description =
            DescriptionDoc.Builder().Text("The option %s is new.", Code("a<b> & c")).Build();

        Assert.Equal(
            "The option <code class=\"highlighter-rouge\">a&lt;b&gt; &amp; c</code> is new.",
            new HtmlFormatter().Format(description));
    }

    [Fact]
    public void TestFormatterCanBeUsedAgain()
    {
        var formatter = new HtmlFormatter();
        Assert.Equal("first", formatter.Format(DescriptionDoc.Builder().Text("first").Build()));
        Assert.Equal("second", formatter.Format(DescriptionDoc.Builder().Text("second").Build()));
    }

    [Fact]
    public void TestDescriptionWithPercents()
    {
        DescriptionDoc description =
            DescriptionDoc.Builder().Text("This is a text that has some percentage value of 20%.").Build();

        Assert.Equal(
            "This is a text that has some percentage value of 20%.", new HtmlFormatter().Format(description));
    }

    [Fact]
    public void TestDescriptionWithMultipleLinks()
    {
        DescriptionDoc description =
            DescriptionDoc.Builder()
                .Text(
                    "This is a text with a link %s and another %s",
                    Link("https://somepage", "to here"),
                    Link("https://link"))
                .Build();

        Assert.Equal(
            "This is a text with a link <a href=\"https://somepage\">to here</a> and another "
                + "<a href=\"https://link\">https://link</a>",
            new HtmlFormatter().Format(description));
    }

    [Fact]
    public void TestDescriptionWithList()
    {
        DescriptionDoc description =
            DescriptionDoc.Builder()
                .Text("This is some list: ")
                .List(
                    Link("http://first_link"),
                    Text("this is second element of list with a %s", Link("https://link")))
                .Build();

        Assert.Equal(
            "This is some list: <ul><li><a href=\"http://first_link\">http://first_link"
                + "</a></li><li>this is second element of list "
                + "with a <a href=\"https://link\">https://link</a></li></ul>",
            new HtmlFormatter().Format(description));
    }

    [Fact]
    public void TestDescriptionWithLineBreak()
    {
        DescriptionDoc description =
            DescriptionDoc.Builder()
                .Text("This is first line.")
                .LineBreak()
                .Text("This is second line.")
                .Build();

        Assert.Equal(
            "This is first line.<br />This is second line.", new HtmlFormatter().Format(description));
    }

    [Fact]
    public void TestDescriptionWithListAndEscaping()
    {
        DescriptionDoc description =
            DescriptionDoc.Builder()
                .Text("This is some list: ")
                .List(Text("this is first element with illegal character '>' and '<'"))
                .Build();

        Assert.Equal(
            "This is some list: <ul><li>this is first element with illegal character "
                + "'&gt;' and '&lt;'</li></ul>",
            new HtmlFormatter().Format(description));
    }
}
