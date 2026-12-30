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

package org.apache.cassandra.index.json.engine;

import java.io.IOException;
import java.util.function.BooleanSupplier;

import org.apache.lucene.index.FilterLeafReader;
import org.apache.lucene.index.Impacts;
import org.apache.lucene.index.ImpactsEnum;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.index.PointValues;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.CompiledAutomaton;

/**
 * A view of a segment in which the enumerations of terms, the documents of a term and the traversals of points end with
 * {@link OperationStoppedException} once the stop signal answers true: the work that a clause does for a whole segment
 * before its first document. The signal is asked every 16 terms, every 65,536 documents of a term or of the points of
 * a cell, and at each move in a tree of points. Between two questions a clause can still read up to 16 whole lists of
 * documents, when it puts the documents of its terms in a set. It is never closed, which would close the segment it
 * wraps.
 */
final class StoppableReader extends FilterLeafReader
{
    /** The terms enumerated between two questions to the stop signal, minus one. */
    private static final int TERMS_BETWEEN_CHECKS_MASK = 15;
    /** The documents read between two questions to the stop signal, minus one. */
    private static final int DOCUMENTS_BETWEEN_CHECKS_MASK = (1 << 16) - 1;

    private final BooleanSupplier stopped;

    StoppableReader(LeafReader in, BooleanSupplier stopped)
    {
        super(in);
        this.stopped = stopped;
    }

    private static void check(BooleanSupplier stopped)
    {
        if (stopped.getAsBoolean())
            throw new OperationStoppedException();
    }

    @Override
    public Terms terms(String field) throws IOException
    {
        Terms terms = in.terms(field);
        return terms == null ? null : new StoppableTerms(terms, stopped);
    }

    @Override
    public PointValues getPointValues(String field) throws IOException
    {
        PointValues points = in.getPointValues(field);
        return points == null ? null : new StoppablePoints(points, stopped);
    }

    /**
     * Nothing read through this view is cached.
     */
    @Override
    public CacheHelper getCoreCacheHelper()
    {
        return null;
    }

    @Override
    public CacheHelper getReaderCacheHelper()
    {
        return null;
    }

    private static final class StoppableTerms extends FilterLeafReader.FilterTerms
    {
        private final BooleanSupplier stopped;

        private StoppableTerms(Terms in, BooleanSupplier stopped)
        {
            super(in);
            this.stopped = stopped;
        }

        @Override
        public TermsEnum iterator() throws IOException
        {
            return new StoppableTermsEnum(in.iterator(), stopped);
        }

        @Override
        public TermsEnum intersect(CompiledAutomaton automaton, BytesRef startTerm) throws IOException
        {
            return new StoppableTermsEnum(in.intersect(automaton, startTerm), stopped);
        }
    }

    private static final class StoppableTermsEnum extends FilterLeafReader.FilterTermsEnum
    {
        private final BooleanSupplier stopped;
        private int calls;

        private StoppableTermsEnum(TermsEnum in, BooleanSupplier stopped)
        {
            super(in);
            this.stopped = stopped;
        }

        private void count()
        {
            if ((calls++ & TERMS_BETWEEN_CHECKS_MASK) == 0)
                check(stopped);
        }

        @Override
        public BytesRef next() throws IOException
        {
            count();
            return in.next();
        }

        @Override
        public SeekStatus seekCeil(BytesRef text) throws IOException
        {
            count();
            return in.seekCeil(text);
        }

        @Override
        public boolean seekExact(BytesRef text) throws IOException
        {
            count();
            return in.seekExact(text);
        }

        @Override
        public PostingsEnum postings(PostingsEnum reuse, int flags) throws IOException
        {
            PostingsEnum reused = reuse instanceof StoppablePostings ? ((StoppablePostings) reuse).wrapped() : reuse;
            return new StoppablePostings(in.postings(reused, flags), stopped);
        }

        @Override
        public ImpactsEnum impacts(int flags) throws IOException
        {
            return new StoppableImpacts(in.impacts(flags), stopped);
        }
    }

    private static final class StoppableImpacts extends ImpactsEnum
    {
        private final ImpactsEnum in;
        private final BooleanSupplier stopped;
        private int calls;

        private StoppableImpacts(ImpactsEnum in, BooleanSupplier stopped)
        {
            this.in = in;
            this.stopped = stopped;
        }

        private void count()
        {
            if ((++calls & DOCUMENTS_BETWEEN_CHECKS_MASK) == 0)
                check(stopped);
        }

        @Override
        public int docID()
        {
            return in.docID();
        }

        @Override
        public int nextDoc() throws IOException
        {
            count();
            return in.nextDoc();
        }

        @Override
        public int advance(int target) throws IOException
        {
            count();
            return in.advance(target);
        }

        @Override
        public long cost()
        {
            return in.cost();
        }

        @Override
        public void advanceShallow(int target) throws IOException
        {
            count();
            in.advanceShallow(target);
        }

        @Override
        public Impacts getImpacts() throws IOException
        {
            return in.getImpacts();
        }

        @Override
        public int freq() throws IOException
        {
            return in.freq();
        }

        @Override
        public int nextPosition() throws IOException
        {
            return in.nextPosition();
        }

        @Override
        public int startOffset() throws IOException
        {
            return in.startOffset();
        }

        @Override
        public int endOffset() throws IOException
        {
            return in.endOffset();
        }

        @Override
        public BytesRef getPayload() throws IOException
        {
            return in.getPayload();
        }
    }

    private static final class StoppablePostings extends FilterLeafReader.FilterPostingsEnum
    {
        private final BooleanSupplier stopped;
        private int calls;

        private StoppablePostings(PostingsEnum in, BooleanSupplier stopped)
        {
            super(in);
            this.stopped = stopped;
        }

        private PostingsEnum wrapped()
        {
            return in;
        }

        private void count()
        {
            if ((++calls & DOCUMENTS_BETWEEN_CHECKS_MASK) == 0)
                check(stopped);
        }

        @Override
        public int nextDoc() throws IOException
        {
            count();
            return in.nextDoc();
        }

        @Override
        public int advance(int target) throws IOException
        {
            count();
            return in.advance(target);
        }
    }

    private static final class StoppablePoints extends PointValues
    {
        private final PointValues in;
        private final BooleanSupplier stopped;

        private StoppablePoints(PointValues in, BooleanSupplier stopped)
        {
            this.in = in;
            this.stopped = stopped;
        }

        @Override
        public PointTree getPointTree() throws IOException
        {
            return new StoppablePointTree(in.getPointTree(), stopped);
        }

        @Override
        public byte[] getMinPackedValue() throws IOException
        {
            return in.getMinPackedValue();
        }

        @Override
        public byte[] getMaxPackedValue() throws IOException
        {
            return in.getMaxPackedValue();
        }

        @Override
        public int getNumDimensions() throws IOException
        {
            return in.getNumDimensions();
        }

        @Override
        public int getNumIndexDimensions() throws IOException
        {
            return in.getNumIndexDimensions();
        }

        @Override
        public int getBytesPerDimension() throws IOException
        {
            return in.getBytesPerDimension();
        }

        @Override
        public long size()
        {
            return in.size();
        }

        @Override
        public int getDocCount()
        {
            return in.getDocCount();
        }
    }

    /**
     * Asks before each move to a child or a sibling, and before the points of a leaf are visited.
     */
    private static final class StoppablePointTree implements PointValues.PointTree
    {
        private final PointValues.PointTree in;
        private final BooleanSupplier stopped;

        private StoppablePointTree(PointValues.PointTree in, BooleanSupplier stopped)
        {
            this.in = in;
            this.stopped = stopped;
        }

        @Override
        public PointValues.PointTree clone()
        {
            return new StoppablePointTree(in.clone(), stopped);
        }

        @Override
        public boolean moveToChild() throws IOException
        {
            check(stopped);
            return in.moveToChild();
        }

        @Override
        public boolean moveToSibling() throws IOException
        {
            check(stopped);
            return in.moveToSibling();
        }

        @Override
        public boolean moveToParent() throws IOException
        {
            return in.moveToParent();
        }

        @Override
        public byte[] getMinPackedValue()
        {
            return in.getMinPackedValue();
        }

        @Override
        public byte[] getMaxPackedValue()
        {
            return in.getMaxPackedValue();
        }

        @Override
        public long size()
        {
            return in.size();
        }

        @Override
        public void visitDocIDs(PointValues.IntersectVisitor visitor) throws IOException
        {
            check(stopped);
            in.visitDocIDs(new StoppableVisitor(visitor, stopped));
        }

        @Override
        public void visitDocValues(PointValues.IntersectVisitor visitor) throws IOException
        {
            check(stopped);
            in.visitDocValues(new StoppableVisitor(visitor, stopped));
        }
    }

    /**
     * Asks every 65,536 documents, since a cell can hold all the points of the segment.
     */
    private static final class StoppableVisitor implements PointValues.IntersectVisitor
    {
        private final PointValues.IntersectVisitor in;
        private final BooleanSupplier stopped;
        private long documents;

        private StoppableVisitor(PointValues.IntersectVisitor in, BooleanSupplier stopped)
        {
            this.in = in;
            this.stopped = stopped;
        }

        private void count(long visited)
        {
            long before = documents;
            documents += visited;
            if (before >>> 16 != documents >>> 16)
                check(stopped);
        }

        @Override
        public void visit(int document) throws IOException
        {
            count(1);
            in.visit(document);
        }

        @Override
        public void visit(DocIdSetIterator iterator) throws IOException
        {
            count(iterator.cost());
            in.visit(iterator);
        }

        @Override
        public void visit(int document, byte[] point) throws IOException
        {
            count(1);
            in.visit(document, point);
        }

        @Override
        public void visit(DocIdSetIterator iterator, byte[] point) throws IOException
        {
            count(iterator.cost());
            in.visit(iterator, point);
        }

        @Override
        public PointValues.Relation compare(byte[] min, byte[] max)
        {
            return in.compare(min, max);
        }

        @Override
        public void grow(int count)
        {
            in.grow(count);
        }
    }
}
