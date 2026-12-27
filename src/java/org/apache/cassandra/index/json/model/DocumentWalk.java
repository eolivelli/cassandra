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

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;

/**
 * Finds the values of a document to index, within the limits, and what is left out. A document that was not validated
 * may be over the limits.
 */
public final class DocumentWalk extends DocumentTraversal<RuntimeException>
{
    /** The marks left by the limits above which one on the whole document replaces them all. */
    static final int MAX_CUTS = 100;

    /**
     * Receives the values, each one once, a container before what it contains.
     */
    public interface Visitor
    {
        /**
         * Called first, and only when the text was parsed.
         */
        void onDocument(ParsedDocument document);

        /**
         * A value that has fields of its own.
         */
        void onValue(ValuePath path, JsonValue value);

        /**
         * A value of which only the existence is indexed: a reserved field, the value of a vector index, a
         * {@code $binary} or an unrepresentable number.
         */
        void onExistence(ValuePath path);

        /**
         * The value is an element of the array; it is passed to {@link #onValue} too.
         */
        void onElement(ValuePath arrayPath, JsonValue element);

        /**
         * The value is a member of the object at one of the value paths; it is passed to {@link #onValue} too, or to
         * {@link #onExistence} when it is that of a vector index. Not called for a {@code $binary} nor for an
         * unrepresentable number.
         */
        void onMemberValue(ValuePath objectPath, JsonValue value);
    }

    private final Visitor visitor;
    private final Set<String> valuePaths;
    private final Set<Cut> cuts = new LinkedHashSet<>();
    private int vectorCuts;
    private boolean isCutAtRoot;
    /** The escaped paths visited before the rest of the document, without those of elements. */
    private final Set<String> visitedFirst = new HashSet<>();
    /** The number of elements visited before the rest of the document, from the first one, by path of the array. */
    private final Map<String, Integer> elementsVisitedFirst = new HashMap<>();

    private DocumentWalk(DocumentLimits limits, PathTree vectorPaths, Set<String> valuePaths, Visitor visitor)
    {
        super(limits, vectorPaths);
        this.valuePaths = valuePaths;
        this.visitor = visitor;
    }

    /**
     * Parses the text and visits its values. A text that is over {@link DocumentLimits#maxDocumentBytes} or
     * {@link DocumentLimits#maxParsedValues} is not parsed, or not to the end: the visitor is not called, and it is not
     * known whether the text is valid.
     *
     * @param utf8 the stored text
     * @param vectorPaths the paths of all the vector indexes of the table
     * @param indexedPaths the paths whose values are visited, with the objects on the way to them
     * @param valuePaths those of the objects whose members are passed to {@link Visitor#onMemberValue}, in the form of
     * {@link EscapedPaths}, without a segment of only digits
     * @param declaredPaths paths to visit before the rest of the document, without {@code _id}
     * @return the marks on what is not indexed; only on the paths of vector indexes when the document is within the
     * limits
     * @throws InvalidJsonException if the text is not a valid document
     */
    public static Set<Cut> walk(ByteBuffer utf8,
                                DocumentLimits limits,
                                PathTree vectorPaths,
                                IndexedPaths indexedPaths,
                                Set<String> valuePaths,
                                PathTree declaredPaths,
                                Visitor visitor) throws InvalidJsonException
    {
        if (limits.isTooLarge(utf8))
            return Set.of(Cut.AT_ROOT);

        ParsedDocument document;
        try
        {
            document = DocumentParser.parse(utf8, limits.maxNumberLength, limits.maxParsedValues, indexedPaths);
        }
        catch (TooManyValuesException e)
        {
            return Set.of(Cut.AT_ROOT);
        }

        visitor.onDocument(document);
        DocumentWalk walk = new DocumentWalk(limits, vectorPaths, valuePaths, visitor);
        for (List<String> path : declaredPaths.paths())
            walk.visitDeclared(document.root(), path);
        walk.traverse(document.root());
        return walk.isCutAtRoot ? Set.of(Cut.AT_ROOT) : Collections.unmodifiableSet(walk.cuts);
    }

    /**
     * Visits the objects on the way, the value, and its elements when it is an array.
     */
    private void visitDeclared(ObjectValue root, List<String> segments)
    {
        ValuePath path = ValuePath.ROOT;
        JsonValue value = root;
        PathTree valueVectorPaths = vectorPaths;
        int depth = 1;
        for (int i = 0; i < segments.size(); i++)
        {
            String name = segments.get(i);
            JsonValue member = ((ObjectValue) value).get(name);
            if (member == null || depth > limits.maxDepth || path.lengthWith(name) > limits.maxPathLength)
                return;

            path = path.member(name);
            valueVectorPaths = child(valueVectorPaths, name);
            if (i < segments.size() - 1 && (member.kind() != Kind.OBJECT || isOpaque(path, valueVectorPaths)))
                return;

            value = member;
            depth++;
            if (path.isEmpty())
                continue;
            if (!visit(path, value, valueVectorPaths, null))
                return;
            visitedFirst.add(path.escaped());
        }

        if (value.kind() != Kind.ARRAY || isOpaque(path, valueVectorPaths) || depth > limits.maxDepth)
            return;
        ArrayValue array = (ArrayValue) value;
        int visited = 0;
        while (visited < array.size() && visit(path.element(visited), array.element(visited), null, path))
            visited++;
        elementsVisitedFirst.put(path.escaped(), visited);
    }

    @Override
    void onMember(ValuePath objectPath, ObjectValue object, String name)
    {
    }

    @Override
    void onContainer(ValuePath path, JsonValue container)
    {
    }

    @Override
    void onLongPath(ValuePath objectPath, @Nullable ValuePath outermostArray)
    {
        addCut(Cut.Kind.BELOW, outermostArray != null ? outermostArray : objectPath);
    }

    @Override
    void onDeepContainer(ValuePath path, JsonValue container, @Nullable ValuePath outermostArray)
    {
        if (container.size() > 0)
            addCut(Cut.Kind.BELOW, outermostArray != null ? outermostArray : path);
    }

    @Override
    void onExcessValue(ValuePath path, @Nullable ValuePath outermostArray)
    {
        if (outermostArray != null)
            addCut(Cut.Kind.BELOW, outermostArray);
        else if (isMemberAtValuePath(path))
            // the mark on the member would not say that the object misses the term of its value
            addCut(Cut.Kind.BELOW, path.parent());
        else
            addCut(Cut.Kind.AT, path);
    }

    @Override
    void onValue(ValuePath path, JsonValue value, boolean isReserved, boolean isVector)
    {
    }

    @Override
    void onVisit(ValuePath path, JsonValue value, boolean isOpaque, boolean isVector)
    {
        if (isVector)
        {
            cuts.add(Cut.at(path.escaped()));
            vectorCuts++;
        }
        boolean hasNoTerm = value.kind() == Kind.BINARY || isUnrepresentable(value);
        if (!hasNoTerm && isMemberAtValuePath(path))
            visitor.onMemberValue(path.parent(), value);
        if (isOpaque || hasNoTerm)
        {
            visitor.onExistence(path);
            return;
        }
        visitor.onValue(path, value);
        if (path.isElement() && !path.parent().isEmpty())
            visitor.onElement(path.parent(), value);
    }

    private boolean isMemberAtValuePath(ValuePath path)
    {
        return !valuePaths.isEmpty() && !path.isElement() && valuePaths.contains(path.parent().escaped());
    }

    private static boolean isUnrepresentable(JsonValue value)
    {
        return value.kind() == Kind.NUMBER && ((NumberValue) value).canonical() == null;
    }

    @Override
    boolean isVisited(ValuePath path)
    {
        if (visitedFirst.isEmpty())
            return false;
        if (!path.isElement())
            return visitedFirst.contains(path.escaped());
        Integer visited = elementsVisitedFirst.get(path.parent().escaped());
        return visited != null && path.position() < visited;
    }

    /**
     * Once the limit is reached, everything left inside an array has the same mark.
     */
    @Override
    boolean canSkipRest(@Nullable ValuePath outermostArray)
    {
        return isLimitReached()
               && (isCutAtRoot
                   || (outermostArray != null && cuts.contains(Cut.below(outermostArray.escaped()))));
    }

    /**
     * Not for the path of a vector: the number of those marks is bounded by the schema, and they do not mean that the
     * document is over a limit.
     */
    private void addCut(Cut.Kind kind, ValuePath path)
    {
        if (isCutAtRoot)
            return;
        cuts.add(new Cut(kind, path.escaped()));
        isCutAtRoot = cuts.size() - vectorCuts > MAX_CUTS;
    }
}
