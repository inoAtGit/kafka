/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.kafka.shell.command;

import org.apache.kafka.image.node.MetadataNode;
import org.apache.kafka.image.node.printer.MetadataNodePrinter;
import org.apache.kafka.shell.state.MetadataShellState;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

@Timeout(value = 120)
public class CommandHandlerTest {
    private MetadataShellState state;

    @BeforeEach
    public void setUp() {
        state = new MetadataShellState();
        state.setRoot(directory(
            node("zeta", "last"),
            directory("alpha",
                node("theta", "other"),
                node("beta", "value"))));
    }

    @Test
    public void testFindRecursivelyListsSortedPathsAndMissingTargets() throws Exception {
        assertEquals(lines(
            "/alpha",
            "/alpha/beta",
            "/alpha/theta",
            "find: /missing: no such file or directory."
        ), run(new FindCommandHandler(List.of("/alpha", "/missing"))));
    }

    @Test
    public void testCatPrintsLeavesAndReportsInvalidTargets() throws Exception {
        assertEquals(lines(
            "value",
            "cat: /alpha: Is a directory",
            "cat: /missing: No such file or directory."
        ), run(new CatCommandHandler(List.of("/alpha/beta", "/alpha", "/missing"))));
    }

    @Test
    public void testTreePrintsNestedNodesAndReportsMissingTargets() throws Exception {
        assertEquals(lines(
            "beta:",
            "  value",
            "theta:",
            "  other",
            "tree: /missing: No such file or directory."
        ), run(new TreeCommandHandler(List.of("/alpha", "/missing"))));
    }

    @Test
    public void testManPrintsCommandHelpAndUnknownCommandMessage() throws Exception {
        String output = run(new ManCommandHandler("find"));
        assertTrue(output.startsWith("find: Search for nodes in the directory hierarchy."));
        assertTrue(output.contains("usage: find"));
        assertTrue(output.contains("The paths to start at."));

        assertEquals(lines(
            "man: unknown command missing. Type help to get a list of commands."
        ), run(new ManCommandHandler("missing")));
    }

    private String run(Commands.Handler handler) throws Exception {
        StringWriter output = new StringWriter();
        try (PrintWriter writer = new PrintWriter(output)) {
            handler.run(Optional.empty(), writer, state);
        }
        return output.toString();
    }

    private static String lines(String... lines) {
        return String.join(System.lineSeparator(), lines) + System.lineSeparator();
    }

    private static TestNode directory(TestNode... children) {
        return directory("", children);
    }

    private static TestNode directory(String name, TestNode... children) {
        return new TestNode(name, null, children);
    }

    private static TestNode node(String name, String value) {
        return new TestNode(name, value);
    }

    private static final class TestNode implements MetadataNode {
        private final String name;
        private final String value;
        private final Map<String, TestNode> children = new LinkedHashMap<>();

        private TestNode(String name, String value, TestNode... children) {
            this.name = name;
            this.value = value;
            for (TestNode child : children) {
                this.children.put(child.name, child);
            }
        }

        @Override
        public boolean isDirectory() {
            return value == null;
        }

        @Override
        public Collection<String> childNames() {
            return children.keySet();
        }

        @Override
        public MetadataNode child(String name) {
            return children.get(name);
        }

        @Override
        public void print(MetadataNodePrinter printer) {
            if (isDirectory()) {
                MetadataNode.super.print(printer);
            } else {
                printer.output(value);
            }
        }
    }
}
