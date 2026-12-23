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

import javax.annotation.Nullable;

/**
 * Turns the text of a number into its canonical value.
 */
public interface NumberClassifier
{
    /**
     * @param text a number in the syntax of JSON, not longer than the limit on the length of numbers
     * @return a {@link Long} or a {@link Double}, or {@code null} when the number is unrepresentable
     */
    @Nullable
    Number canonical(String text);
}
