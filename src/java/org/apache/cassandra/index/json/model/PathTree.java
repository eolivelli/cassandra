/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.json.model;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

/**
 * An immutable set of paths of member names, in the order in which they were given and by name.
 */
public final class PathTree
{
    public static final PathTree EMPTY = of(Collections.emptyList());

    /** Of the root of the tree only. */
    private final List<List<String>> paths;
    private final Map<String, PathTree> children;
    /** Not final: it is written before the root is created, whose final fields make the whole tree safe to publish. */
    private boolean isPath;

    private PathTree(List<List<String>> paths, Map<String, PathTree> children)
    {
        this.paths = paths;
        this.children = children;
    }

    /**
     * @param escapedPaths paths in the form of {@link EscapedPaths}, not the root, without a segment of only digits
     */
    public static PathTree of(Collection<String> escapedPaths)
    {
        List<List<String>> paths = new ArrayList<>(escapedPaths.size());
        Map<String, PathTree> children = new HashMap<>();
        for (String path : escapedPaths)
        {
            List<String> segments = EscapedPaths.split(path);
            if (segments.isEmpty())
                throw new IllegalArgumentException("The root is not allowed in a set of paths");

            PathTree node = null;
            for (String segment : segments)
            {
                if (EscapedPaths.isAllDigits(segment))
                    throw new IllegalArgumentException("A segment of only digits is not allowed: " +
                                                       EscapedPaths.quote(path));
                Map<String, PathTree> siblings = node == null ? children : node.children;
                node = siblings.computeIfAbsent(segment,
                                                name -> new PathTree(Collections.emptyList(), new HashMap<>()));
            }
            node.isPath = true;
            paths.add(segments);
        }
        return new PathTree(paths, children);
    }

    /**
     * @return the segments of every path, in the order in which the paths were given; for the root of the tree
     */
    List<List<String>> paths()
    {
        return paths;
    }

    @Nullable
    public PathTree child(String name)
    {
        return children.get(name);
    }

    /**
     * @return whether the names that lead to this node are a path of the set
     */
    public boolean isPath()
    {
        return isPath;
    }
}
