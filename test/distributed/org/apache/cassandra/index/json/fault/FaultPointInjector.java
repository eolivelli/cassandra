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

package org.apache.cassandra.index.json.fault;

import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.asm.Advice;
import net.bytebuddy.description.method.MethodDescription;
import net.bytebuddy.description.type.TypeDescription;
import net.bytebuddy.dynamic.DynamicType;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.matcher.ElementMatcher;

import static net.bytebuddy.matcher.ElementMatchers.isAbstract;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.not;

/**
 * Adds {@link FaultPoints} to a class of an instance of an in-JVM dtest, from {@code withInstanceInitializer}:
 * <pre>
 * {@code (cl, node) -> FaultPointInjector.of(Tracker.class).before("addSSTables", "add sstables on " + node).install(cl)}
 * </pre>
 * The points are common to all the instances, hence the number of the node in the name.
 * <p>
 * All the points of a class must be added by one call of {@link #install}, which must come before the class is loaded.
 */
public final class FaultPointInjector
{
    private final Class<?> target;
    private DynamicType.Builder<?> builder;

    private FaultPointInjector(Class<?> target)
    {
        this.target = target;
        builder = new ByteBuddy().redefine(target);
    }

    public static FaultPointInjector of(Class<?> target)
    {
        return new FaultPointInjector(target);
    }

    /** For a class that is not visible. */
    public static FaultPointInjector of(String className)
    {
        try
        {
            return of(Class.forName(className, false, FaultPointInjector.class.getClassLoader()));
        }
        catch (ClassNotFoundException e)
        {
            throw new IllegalArgumentException(e);
        }
    }

    /** Adds a point at the start of every overload of a method that the class itself declares. */
    public FaultPointInjector before(String method, String point)
    {
        return visit(BeforeAdvice.class, method, point);
    }

    /** Adds a point at the end of every overload of a method that the class itself declares, not reached when the method throws. */
    public FaultPointInjector after(String method, String point)
    {
        return visit(AfterAdvice.class, method, point);
    }

    public void install(ClassLoader classLoader)
    {
        builder.make().load(classLoader, ClassLoadingStrategy.Default.INJECTION);
    }

    private FaultPointInjector visit(Class<?> advice, String method, String point)
    {
        ElementMatcher.Junction<MethodDescription> matcher = named(method).and(not(isAbstract()));
        if (TypeDescription.ForLoadedType.of(target).getDeclaredMethods().filter(matcher).isEmpty())
            throw new IllegalArgumentException(target.getName() + " does not declare a method " + method + " with a body");
        builder = builder.visit(Advice.withCustomMapping().bind(Point.class, point).to(advice).on(matcher));
        return this;
    }

    @Retention(RetentionPolicy.RUNTIME)
    @interface Point
    {
    }

    /** Its code is copied into the methods. */
    static final class BeforeAdvice
    {
        @Advice.OnMethodEnter
        static void enter(@Point String point)
        {
            FaultPoints.hit(point);
        }
    }

    /** Its code is copied into the methods. */
    static final class AfterAdvice
    {
        @Advice.OnMethodExit
        static void exit(@Point String point)
        {
            FaultPoints.hit(point);
        }
    }
}
