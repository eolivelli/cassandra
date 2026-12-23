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

import java.math.BigDecimal;
import java.math.BigInteger;

/**
 * A classifier for the tests of the document model.
 */
final class TestNumbers
{
    static final NumberClassifier CLASSIFIER = TestNumbers::canonical;

    private static final double TWO_TO_63 = 0x1p63;

    private TestNumbers()
    {
    }

    private static Number canonical(String text)
    {
        double nearest = Double.parseDouble(text);
        if (Double.isInfinite(nearest))
            return null;
        if (nearest == 0)
            return 0L;
        if (Math.abs(nearest) < 1 || Math.abs(nearest) > TWO_TO_63)
            return nearest;
        BigDecimal exact = new BigDecimal(text);
        if (exact.stripTrailingZeros().scale() <= 0)
        {
            BigInteger integer = exact.toBigIntegerExact();
            if (integer.bitLength() < Long.SIZE)
                return integer.longValue();
        }
        if (nearest == Math.rint(nearest) && nearest < TWO_TO_63)
            return (long) nearest;
        return nearest;
    }
}
