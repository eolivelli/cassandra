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

import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;

/**
 * Goes over the values of a document in document order, depth first, and counts them. The validation and the walk of
 * the indexer are both this traversal, so a document that is accepted is never cut by a limit.
 * <p>
 * The root and its member with an empty name are not visited, since their path is empty: only their members and
 * elements are. A reserved field and the value at the path of a vector index are <i>opaque</i>: one scalar, whatever
 * they contain.
 * <p>
 * It is recursive, but no deeper than {@link DocumentLimits#maxDepth}, which is at most
 * {@link DocumentLimits#MAX_DEPTH}.
 */
abstract class DocumentTraversal<E extends Exception>
{
    private static final Set<String> RESERVED_FIELDS = Set.of("$vector", "$vectorize", "$lexical");

    final DocumentLimits limits;
    final PathTree vectorPaths;
    private int visitedValues;

    DocumentTraversal(DocumentLimits limits, PathTree vectorPaths)
    {
        this.limits = limits;
        this.vectorPaths = vectorPaths;
    }

    /**
     * A member is reached, before any test of its path.
     */
    abstract void onMember(ValuePath objectPath, ObjectValue object, String name) throws E;

    /**
     * The path of a member of the object is too long: the member is not visited.
     *
     * @param outermostArray the outermost array around the object, if any
     */
    abstract void onLongPath(ValuePath objectPath, @Nullable ValuePath outermostArray) throws E;

    /**
     * The container is too deep: its content is not visited.
     *
     * @param outermostArray the outermost array around the container, or the container itself when it is an array
     */
    abstract void onDeepContainer(ValuePath path, JsonValue container, @Nullable ValuePath outermostArray) throws E;

    /**
     * The members or the elements of the container are visited next.
     */
    abstract void onContainer(ValuePath path, JsonValue container) throws E;

    /**
     * A value is reached, before any limit but that on the length of its path, also when its path is empty. It is
     * opaque when it is reserved or at the path of a vector index; {@code $vector} is only reserved, also when it has
     * an index.
     */
    abstract void onValue(ValuePath path, JsonValue value, boolean isReserved, boolean isVector) throws E;

    /**
     * The value is visited: it is within the limits, and was not visited before.
     */
    abstract void onVisit(ValuePath path, JsonValue value, boolean isOpaque, boolean isVector) throws E;

    /**
     * The limit on the number of values is reached: the value is not visited, nor anything below it.
     *
     * @param outermostArray the outermost array around the value, if any
     */
    abstract void onExcessValue(ValuePath path, @Nullable ValuePath outermostArray) throws E;

    abstract boolean isVisited(ValuePath path);

    /**
     * @param outermostArray the outermost array around the next values, if any
     * @return whether the values that follow in the same container can be left out
     */
    abstract boolean canSkipRest(@Nullable ValuePath outermostArray);

    final void traverse(ObjectValue root) throws E
    {
        contents(ValuePath.ROOT, root, 1, null, vectorPaths);
    }

    final boolean isLimitReached()
    {
        return visitedValues >= limits.maxIndexedValues;
    }

    /**
     * Counts the value and visits it, once, unless the limit is reached.
     *
     * @param vectorPaths those that start with the path of the value, if any
     * @param outermostArray the outermost array around the value, if any
     * @return whether the value is visited, now or before
     */
    final boolean visit(ValuePath path,
                        JsonValue value,
                        @Nullable PathTree vectorPaths,
                        @Nullable ValuePath outermostArray) throws E
    {
        if (isVisited(path))
            return true;
        if (isLimitReached())
        {
            onExcessValue(path, outermostArray);
            return false;
        }
        visitedValues++;
        onVisit(path, value, isOpaque(path, vectorPaths), isVector(path, vectorPaths));
        return true;
    }

    static boolean isReserved(ValuePath objectPath, String name)
    {
        return objectPath.isRoot() && RESERVED_FIELDS.contains(name);
    }

    private static boolean isReserved(ValuePath path)
    {
        return !path.isRoot() && isReserved(path.parent(), path.segment());
    }

    /**
     * @param vectorPaths those that start with the path of the value, if any
     */
    static boolean isOpaque(ValuePath path, @Nullable PathTree vectorPaths)
    {
        return isReserved(path) || isVector(path, vectorPaths);
    }

    private static boolean isVector(ValuePath path, @Nullable PathTree vectorPaths)
    {
        return vectorPaths != null && vectorPaths.isPath() && !isReserved(path);
    }

    @Nullable
    static PathTree child(@Nullable PathTree paths, String name)
    {
        return paths == null ? null : paths.child(name);
    }

    /**
     * @param depth of the value, if it is a container
     * @param vectorPaths those that start with the path of the value, if any
     */
    private void value(ValuePath path,
                       JsonValue value,
                       int depth,
                       @Nullable ValuePath outermostArray,
                       @Nullable PathTree vectorPaths) throws E
    {
        onValue(path, value, isReserved(path), isVector(path, vectorPaths));
        boolean isContainer = value.isContainer() && !isOpaque(path, vectorPaths);
        boolean isDeep = isContainer && depth > limits.maxDepth;
        ValuePath arrayOfContent = outermostArray == null && value.kind() == Kind.ARRAY ? path : outermostArray;
        if (isDeep)
            onDeepContainer(path, value, arrayOfContent);
        if (!path.isEmpty() && !visit(path, value, vectorPaths, outermostArray))
            return;
        if (isContainer && !isDeep)
            contents(path, value, depth, arrayOfContent, vectorPaths);
    }

    private void contents(ValuePath path,
                          JsonValue container,
                          int depth,
                          @Nullable ValuePath outermostArray,
                          @Nullable PathTree vectorPaths) throws E
    {
        onContainer(path, container);
        if (container.kind() == Kind.ARRAY)
        {
            ArrayValue array = (ArrayValue) container;
            // the path of a vector index has no array position
            for (int i = 0; i < array.size() && !canSkipRest(outermostArray); i++)
                value(path.element(i), array.element(i), depth + 1, outermostArray, null);
            return;
        }

        ObjectValue object = (ObjectValue) container;
        for (int i = 0; i < object.size() && !canSkipRest(outermostArray); i++)
        {
            String name = object.name(i);
            onMember(path, object, name);
            if (path.lengthWith(name) > limits.maxPathLength)
            {
                onLongPath(path, outermostArray);
                continue;
            }
            value(path.member(name), object.value(i), depth + 1, outermostArray, child(vectorPaths, name));
        }
    }
}
