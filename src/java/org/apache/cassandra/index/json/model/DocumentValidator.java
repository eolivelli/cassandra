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
import java.util.ArrayDeque;
import java.util.Deque;
import javax.annotation.Nullable;

import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;

/**
 * Decides whether the index accepts a document. The answer depends on the arguments only.
 */
public final class DocumentValidator extends DocumentTraversal<InvalidJsonException>
{
    private int properties;

    private DocumentValidator(DocumentLimits limits, PathTree vectorPaths)
    {
        super(limits, vectorPaths);
    }

    /**
     * @param utf8 the text to store
     * @param vectorPaths the paths of all the vector indexes of the table
     * @param indexedPaths the paths that are indexed. The rules and the limits apply to the values there and to the
     * objects on the way to them; the size of the text, the number of parsed values, the duplicate members and the lone
     * surrogates are those of the whole document
     * @throws InvalidJsonException if the document is not valid JSON, exceeds a limit or breaks a rule of the index
     */
    public static void validate(ByteBuffer utf8,
                                DocumentLimits limits,
                                PathTree vectorPaths,
                                IndexedPaths indexedPaths) throws InvalidJsonException
    {
        if (limits.isTooLarge(utf8))
            throw new InvalidJsonException("The document has " + utf8.remaining() + " bytes, more than " +
                                           limits.maxDocumentBytes);

        ParsedDocument document = DocumentParser.parse(utf8, limits.maxNumberLength, limits.maxParsedValues,
                                                       indexedPaths);
        if (document.duplicateMember() != null)
            throw InvalidJsonException.at(document.duplicateMember(), "Duplicate member name");
        if (document.loneSurrogate() != null)
            throw InvalidJsonException.at(document.loneSurrogate(), "String with a lone surrogate");
        new DocumentValidator(limits, vectorPaths).traverse(document.root());
    }

    @Override
    void onMember(ValuePath objectPath, ObjectValue object, String name) throws InvalidJsonException
    {
        properties++;
        if (properties > limits.maxProperties)
            throw new InvalidJsonException("The document has more than " + limits.maxProperties + " object members");
        if (!isReserved(objectPath, name))
            checkName(objectPath, object, name);
    }

    private static void checkName(ValuePath path, ObjectValue object, String name) throws InvalidJsonException
    {
        if (!name.startsWith("$"))
            return;
        if (object.size() == 1 && !path.isRoot() && SpecialNames.isExtendedValue(name))
            throw InvalidJsonException.at(path.escaped(), "Object that is not a valid " + name + " value");
        throw InvalidJsonException.at(path.escaped(), "Member name that starts with $");
    }

    @Override
    void onLongPath(ValuePath objectPath, @Nullable ValuePath outermostArray) throws InvalidJsonException
    {
        throw InvalidJsonException.at(objectPath.escaped(), "Member whose path has more than " + limits.maxPathLength +
                                                            " characters");
    }

    @Override
    void onDeepContainer(ValuePath path, JsonValue container, @Nullable ValuePath outermostArray)
    throws InvalidJsonException
    {
        throw InvalidJsonException.at(path.escaped(), "More than " + limits.maxDepth + " nested containers");
    }

    @Override
    void onContainer(ValuePath path, JsonValue container) throws InvalidJsonException
    {
        if (container.kind() == Kind.ARRAY && container.size() > limits.maxArrayLength)
            throw InvalidJsonException.at(path.escaped(), "Array of " + container.size() + " elements, more than " +
                                                          limits.maxArrayLength);
    }

    @Override
    void onValue(ValuePath path, JsonValue value, boolean isReserved, boolean isVector) throws InvalidJsonException
    {
        if (isReserved)
            return;
        if (isVector)
            checkVector(path, value);
        else
            checkNumber(path, value);
    }

    @Override
    void onVisit(ValuePath path, JsonValue value, boolean isOpaque, boolean isVector)
    {
    }

    @Override
    void onExcessValue(ValuePath path, @Nullable ValuePath outermostArray) throws InvalidJsonException
    {
        throw new InvalidJsonException("The document has more than " + limits.maxIndexedValues + " values to index");
    }

    @Override
    boolean isVisited(ValuePath path)
    {
        return false;
    }

    @Override
    boolean canSkipRest(@Nullable ValuePath outermostArray)
    {
        return false;
    }

    private void checkNumber(ValuePath path, JsonValue value) throws InvalidJsonException
    {
        if (value.kind() == Kind.NUMBER && ((NumberValue) value).canonical() == null)
            throw InvalidJsonException.at(path.escaped(), "Number out of range, or with more than " +
                                                          limits.maxNumberLength + " characters");
    }

    /**
     * The limits do not apply inside the value of a vector index, the other rules do. Not recursive, since the depth is
     * not limited there.
     */
    private void checkVector(ValuePath path, JsonValue vector) throws InvalidJsonException
    {
        Deque<JsonValue> pending = new ArrayDeque<>();
        pending.add(vector);
        while (!pending.isEmpty())
        {
            JsonValue value = pending.poll();
            checkNumber(path, value);
            if (value.kind() == Kind.ARRAY)
            {
                ArrayValue array = (ArrayValue) value;
                for (int i = 0; i < array.size(); i++)
                    pending.add(array.element(i));
            }
            else if (value.kind() == Kind.OBJECT)
            {
                ObjectValue object = (ObjectValue) value;
                for (int i = 0; i < object.size(); i++)
                {
                    checkName(path, object, object.name(i));
                    pending.add(object.value(i));
                }
            }
        }
    }
}
